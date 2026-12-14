import os,base64,io,re,zipfile
from pathlib import Path
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
v=os.environ['VERSION']
if not re.fullmatch(r'(?:0|[1-9][0-9]{0,5})(?:\.(?:0|[1-9][0-9]{0,5})){2}(?:-beta\.[1-9][0-9]{0,5})?',v):
    raise ValueError('Expected 1.0.1 or 1.0.1-beta.1')
buf=io.BytesIO()
with zipfile.ZipFile(buf,'w',zipfile.ZIP_DEFLATED) as z:
    for name in 'Scanner.html server.py endpoints.py markets.json depth.py live.py requirements.txt test_depth.py test_live.py'.split():
        z.write(Path('app')/name,name)
    z.writestr('version.txt',v)
data=buf.getvalue()
key=Ed25519PrivateKey.from_private_bytes(base64.b64decode(os.environ['SIGN_KEY'].strip()))
Path('ScannerPro.sp').write_bytes(key.sign(data)+data)
