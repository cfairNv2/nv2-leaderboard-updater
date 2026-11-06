"""Provision a GitHub App key into the private repository without printing it.

Uses the existing local GitHub credential only for provisioning. That credential
is never uploaded to Actions. The app's downloaded PEM is sealed with GitHub's
repository public key before upload and can then be removed from the computer.
"""

import argparse
import base64
import subprocess
from pathlib import Path

import requests
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from nacl.public import PublicKey, SealedBox


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--pem-file', type=Path, required=True)
    parser.add_argument('--app-id', required=True)
    parser.add_argument('--remove-source', action='store_true')
    args = parser.parse_args()
    path = args.pem_file.resolve(strict=True)
    if path.suffix.lower() != '.pem' or not args.app_id.isdigit():
        raise RuntimeError('Expected a GitHub App PEM download and numeric App ID.')
    pem = path.read_bytes()
    if not isinstance(serialization.load_pem_private_key(pem, password=None), rsa.RSAPrivateKey):
        raise RuntimeError('Expected an RSA GitHub App key.')
    credential = subprocess.run(['git', 'credential', 'fill'],
        input='protocol=https\nhost=github.com\n\n', text=True, capture_output=True, check=True)
    values = dict(line.split('=', 1) for line in credential.stdout.splitlines() if '=' in line)
    session = requests.Session()
    session.headers.update({'Authorization': 'Bearer ' + values['password'],
        'Accept': 'application/vnd.github+json', 'X-GitHub-Api-Version': '2022-11-28'})
    base = 'https://api.github.com/repos/cfairNv2/nv2-leaderboard-updater'
    response = session.get(base, timeout=30)
    response.raise_for_status()
    if response.json().get('private') is not True:
        raise RuntimeError('The secret destination is not a private repository.')
    response = session.get(base + '/actions/secrets/public-key', timeout=30)
    response.raise_for_status()
    public_key = response.json()
    encrypted = SealedBox(PublicKey(base64.b64decode(public_key['key']))).encrypt(pem)
    response = session.put(base + '/actions/secrets/SITE_APP_PRIVATE_KEY', json={
        'key_id': public_key['key_id'], 'encrypted_value': base64.b64encode(encrypted).decode()}, timeout=30)
    response.raise_for_status()
    response = session.get(base + '/actions/variables/SITE_APP_ID', timeout=30)
    payload = {'name': 'SITE_APP_ID', 'value': args.app_id}
    response = (session.patch(base + '/actions/variables/SITE_APP_ID', json=payload, timeout=30)
                if response.status_code == 200 else session.post(base + '/actions/variables', json=payload, timeout=30))
    response.raise_for_status()
    if args.remove_source:
        path.unlink()
    print('Configured encrypted SITE_APP_PRIVATE_KEY and SITE_APP_ID in the private updater repository.')


if __name__ == '__main__':
    main()
