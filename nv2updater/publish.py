from __future__ import annotations

import time
from datetime import datetime, timezone
from pathlib import Path

import requests


FILES = ('metanet_leaderboards.csv', 'user_leaderboards.json',
         'user_level_details.json', 'site_metadata.json')


class Publisher:
    def __init__(self, repository: str, token: str = '', *, app_id='', private_key=''):
        if repository != 'cfairNv2/nv2-metanet-records':
            raise RuntimeError('Unexpected publication target.')
        self.base = 'https://api.github.com/repos/' + repository
        self.session = requests.Session()
        self.session.headers.update({'Accept': 'application/vnd.github+json', 'X-GitHub-Api-Version': '2022-11-28'})
        self.token, self.app_id, self.private_key = token, app_id, private_key
        self.expires = 0
        if not token and not (app_id and private_key):
            raise RuntimeError('Configure the site GitHub App or SITE_PUBLISH_TOKEN.')

    def authorize(self):
        if self.app_id and time.time() >= self.expires - 300:
            import jwt
            now = int(time.time())
            signed = jwt.encode({'iat': now - 60, 'exp': now + 540, 'iss': self.app_id}, self.private_key, algorithm='RS256')
            headers = {'Authorization': 'Bearer ' + signed, 'Accept': 'application/vnd.github+json'}
            installation = requests.get(self.base + '/installation', headers=headers, timeout=30)
            if not installation.ok:
                raise RuntimeError('The publishing GitHub App is not installed on the website repository.')
            response = requests.post('https://api.github.com/app/installations/' + str(installation.json()['id']) + '/access_tokens',
                headers=headers, json={'repositories': ['nv2-metanet-records'],
                'permissions': {'contents': 'write', 'actions': 'read'}}, timeout=30)
            if not response.ok:
                raise RuntimeError('Could not obtain a repository-scoped publishing token.')
            body = response.json()
            self.token = body['token']
            self.expires = datetime.fromisoformat(body['expires_at'].replace('Z', '+00:00')).timestamp()
        self.session.headers['Authorization'] = 'Bearer ' + self.token

    def api(self, method, suffix, **kwargs):
        self.authorize()
        for attempt in range(4):
            response = self.session.request(method, self.base + suffix, timeout=(5, 60), **kwargs)
            if response.status_code < 500 and response.status_code != 429:
                break
            time.sleep(2 ** attempt)
        if not response.ok:
            raise RuntimeError(f'GitHub {method} {suffix.split("?")[0]} failed: HTTP {response.status_code}.')
        return response.json() if response.content else {}

    def preflight(self):
        repo = self.api('GET', '')
        if repo['private'] or repo['default_branch'] != 'main':
            raise RuntimeError('The website publication target has changed.')
        self.api('GET', '/actions/workflows/deploy-pages.yml')

    def publish(self, output: Path) -> str:
        # This allowlist prevents source, credentials, snapshots, or full UL boards
        # from ever being included in a public commit.
        blobs = []
        for name in FILES:
            blob = self.api('POST', '/git/blobs', json={
                'content': (output / name).read_text(encoding='utf-8'), 'encoding': 'utf-8'})
            blobs.append({'path': 'site/' + name, 'mode': '100644', 'type': 'blob', 'sha': blob['sha']})
        for attempt in range(3):
            parent = self.api('GET', '/git/ref/heads/main')['object']['sha']
            tree = self.api('GET', '/git/commits/' + parent)['tree']['sha']
            new_tree = self.api('POST', '/git/trees', json={'base_tree': tree, 'tree': blobs})['sha']
            commit = self.api('POST', '/git/commits', json={
                'message': 'Refresh Nv2 leaderboard data', 'tree': new_tree, 'parents': [parent],
                'author': {'name': 'Nv2 Leaderboards', 'email': 'nv2-leaderboards@users.noreply.github.com'}})['sha']
            response = self.session.patch(self.base + '/git/refs/heads/main',
                                          json={'sha': commit, 'force': False}, timeout=(5, 60))
            if response.ok:
                self.wait_for_deployment(commit)
                return commit
            if response.status_code != 422 or attempt == 2:
                raise RuntimeError(f'Could not advance the site branch: HTTP {response.status_code}.')
        raise RuntimeError('Site branch changed repeatedly during publication.')

    def wait_for_deployment(self, sha: str):
        deadline = time.monotonic() + 600
        while time.monotonic() < deadline:
            runs = self.api('GET', '/actions/runs', params={'head_sha': sha, 'per_page': 20})['workflow_runs']
            for run in runs:
                if not run['path'].endswith('/deploy-pages.yml'):
                    continue
                if run['status'] == 'completed':
                    if run['conclusion'] != 'success':
                        raise RuntimeError('GitHub Pages deployment failed; the next run will retry publication.')
                    return
            time.sleep(15)
        raise RuntimeError('Timed out waiting for GitHub Pages; the next run will verify and republish.')
