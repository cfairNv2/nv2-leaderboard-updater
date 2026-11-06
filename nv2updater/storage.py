from __future__ import annotations

import gzip
import hashlib
import json
import shutil
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path


class Storage:
    """Durable private snapshots; Actions caches/artifacts are not the database."""
    MANIFEST = 'nv2/current.json'

    def __init__(self, s3, bucket: str):
        self.s3 = s3
        self.bucket = bucket

    def manifest(self) -> dict:
        from botocore.exceptions import ClientError
        try:
            response = self.s3.get_object(Bucket=self.bucket, Key=self.MANIFEST)
        except ClientError as exc:
            if exc.response['Error']['Code'] in ('NoSuchKey', '404'):
                return {'schema': 1, 'state': {}, 'active': None, 'full': None, 'history': []}
            raise
        value = json.loads(response['Body'].read())
        if value.get('schema') != 1:
            raise RuntimeError('Unsupported private snapshot format.')
        return value

    def download(self, descriptor: dict | None, destination: Path):
        if descriptor is None:
            return
        compressed = destination.with_suffix('.download.gz')
        self.s3.download_file(self.bucket, descriptor['key'], str(compressed))
        with compressed.open('rb') as stream:
            digest = hashlib.file_digest(stream, 'sha256').hexdigest()
        if digest != descriptor['sha256']:
            raise RuntimeError('Private database snapshot failed its checksum.')
        with gzip.open(compressed, 'rb') as source, destination.open('wb') as target:
            shutil.copyfileobj(source, target)
        compressed.unlink()

    def cleanup_orphans(self, manifest: dict):
        keep = {item[k]['key'] for item in [manifest, *manifest.get('history', [])]
                for k in ('active', 'full') if item.get(k)}
        cutoff = datetime.now(timezone.utc) - timedelta(days=7)
        pages = self.s3.get_paginator('list_objects_v2').paginate(
            Bucket=self.bucket, Prefix='nv2/snapshots/')
        for page in pages:
            for item in page.get('Contents', []):
                if item['Key'] not in keep and item['LastModified'] < cutoff:
                    self.s3.delete_object(Bucket=self.bucket, Key=item['Key'])

    def _upload(self, path: Path, kind: str, generation: str) -> dict:
        compressed = path.with_suffix('.upload.gz')
        with path.open('rb') as source, compressed.open('wb') as raw:
            with gzip.GzipFile(fileobj=raw, mode='wb', mtime=0, compresslevel=3) as target:
                shutil.copyfileobj(source, target)
        with compressed.open('rb') as stream:
            digest = hashlib.file_digest(stream, 'sha256').hexdigest()
        key = f'nv2/snapshots/{generation}/{kind}.sqlite.gz'
        if compressed.stat().st_size > 512 * 1048576:
            raise RuntimeError('Snapshot exceeds the 512 MiB cost-control limit; previous cloud state was preserved.')
        self.s3.upload_file(str(compressed), self.bucket, key)
        size = compressed.stat().st_size
        print(f'Private {kind} snapshot: {size / 1048576:.2f} MiB.')
        compressed.unlink()
        return {'key': key, 'sha256': digest, 'bytes': size}

    def save(self, previous: dict, state: dict, *, active: Path | None = None,
             full: Path | None = None, active_changed=False, full_changed=False,
             clear_full=False) -> dict:
        generation = uuid.uuid4().hex
        value = {'schema': 1, 'generation': generation, 'state': dict(state),
                 'active': previous.get('active'), 'full': previous.get('full')}
        if active_changed:
            value['active'] = self._upload(active, 'active', generation)
        if clear_full:
            value['full'] = None
        elif full_changed:
            value['full'] = self._upload(full, 'full', generation)
        old = {k: v for k, v in previous.items() if k != 'history'}
        history = ([old] if previous.get('generation') else []) + previous.get('history', [])
        value['history'] = history[:3]
        # Snapshot objects are uploaded before this single manifest switch.
        self.s3.put_object(Bucket=self.bucket, Key=self.MANIFEST,
                           Body=(json.dumps(value, separators=(',', ':')) + '\n').encode(),
                           ContentType='application/json')
        keep = {item[k]['key'] for item in [value, *value['history']]
                for k in ('active', 'full') if item.get(k)}
        for expired in history[3:]:
            for kind in ('active', 'full'):
                descriptor = expired.get(kind)
                if descriptor and descriptor['key'] not in keep:
                    self.s3.delete_object(Bucket=self.bucket, Key=descriptor['key'])
        return value
