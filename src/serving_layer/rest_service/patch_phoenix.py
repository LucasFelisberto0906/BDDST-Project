from pathlib import Path
from importlib.metadata import distribution

driver = distribution("phoenixdb")

if driver.version != "1.2.0":
    raise RuntimeError("This patch requires phoenixdb 1.2.0")

path = Path(driver.locate_file("phoenixdb/__init__.py"))
source = path.read_text(encoding="utf-8")

replacements = [
    (
        "\nimport gssapi\n",
        "\n"
    ),
    (
        "\nfrom requests_gssapi import HTTPSPNEGOAuth\n",
        "\n"
    ),
    (
        '    if auth == "SPNEGO":\n',
        '    if auth == "SPNEGO":\n'
        '        from requests_gssapi import HTTPSPNEGOAuth\n'
    ),
    (
        '        if authentication == "SPNEGO":\n',
        '        if authentication == "SPNEGO":\n'
        '            import gssapi\n'
        '            from requests_gssapi import HTTPSPNEGOAuth\n'
    )
]

for old, new in replacements:
    if source.count(old) != 1:
        raise RuntimeError("Unexpected Phoenix driver source")

    source = source.replace(old, new, 1)

compile(source, str(path), "exec")

path.write_text(source, encoding="utf-8")

print("Phoenix compatibility patch applied successfully.")