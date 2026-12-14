from base64 import b64encode
import json
import os
import ssl
from pathlib import Path
from urllib.request import Request, urlopen

account = Path('/var/run/secrets/kubernetes.io/serviceaccount')
api = f"https://{os.environ['KUBERNETES_SERVICE_HOST']}:{os.environ['KUBERNETES_SERVICE_PORT']}"
url = f'{api}/api/v1/namespaces/krunner-jobs/secrets/buildkit-client'
tls = ssl.create_default_context(cafile=str(account / 'ca.crt'))
headers = {'Authorization': 'Bearer ' + (account / 'token').read_text().strip()}


def client_secret():
    request = Request(url, headers=headers)
    with urlopen(request, context=tls, timeout=10) as response:
        return json.load(response)


def sync():
    # Read the destination first so a concurrent sync cannot roll credentials back.
    target = client_secret()
    # Pin a single kubelet projection so a rotation cannot mix two keypairs.
    source = Path('/client/..data').resolve(strict=True)
    keys = ('ca.crt', 'tls.crt', 'tls.key')
    data = {key: b64encode((source / key).read_bytes()).decode() for key in keys}
    if not all(data.values()):
        raise SystemExit('Incomplete BuildKit client credentials; keeping the previous copy')

    if data == target.get('data'):
        return

    patch = [
        {'op': 'test', 'path': '/metadata/resourceVersion', 'value': target['metadata']['resourceVersion']},
        {'op': 'add', 'path': '/data', 'value': data},
    ]
    request = Request(url, method='PATCH', headers=headers, data=json.dumps(patch).encode())
    request.add_header('Content-Type', 'application/json-patch+json')
    with urlopen(request, context=tls, timeout=10):
        print('Updated BuildKit client credentials')


sync()
