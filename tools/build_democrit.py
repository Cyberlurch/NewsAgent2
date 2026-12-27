"""Build the public Democrit reader. Only the resulting index.html is deployed."""
import argparse
import base64
import hashlib
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from build_cybermed_site import build, ROOT, WEB

FEED = "https://raw.githubusercontent.com/Cyberlurch/NewsAgent2/cybermed-reader/archive.json"


def public_page(page):
    # Filter the application only. Never transform bibliographic titles or links.
    start = page.index("<script>") + len("<script>")
    end = page.index("</script>", start)
    script = re.sub(r"/\* offline \*/.*?/\* end offline \*/", "", page[start:end], flags=re.S)
    script = script.replace('<button type="button" class="textlink" data-page="mail">Nyhetsbrev</button>', "")
    script = script.replace(
        '<button class="textlink" data-act="import">Läs in arkivfil</button>'
        '<input type="file" id="file" accept=".json,application/json" hidden>',
        '<a class="textlink" href="/integritet.html">Integritet</a>',
    )
    for old, new in [
        ("Dokumentation / Cosmic", "Klinisk dokumentation"),
        ("IVA / UVE", "Intensivvård"),
        ("['Operation','cross'", "['Anestesi och operation','cross'"),
        ("Klinikgemensamt", "Övriga ämnen"),
        ("Ansvarsområden", "Ämnesområden"),
        ("ansvarsområden", "ämnesområden"),
        ("Cybermed är ett litteratururval från NewsAgent, Democrit. Webbplatsen är fristående från Region Halland.",
         "Democrit sammanställer medicinsk litteratur med NewsAgent. Sammanfattningar kan innehålla fel. Läs originalet innan du drar kliniska slutsatser."),
        (" Administrativa uppdrag och personnamn ingår inte.", ""),
        ("Läs in en ny arkivfil från NewsAgent vid behov. Sparade artiklar och ämnesval lagras lokalt, mottagarlistor endast i flikens minne.",
         "När sidan öppnas hämtar webbläsaren ett offentligt litteraturindex från GitHub. GitHub ser din IP-adress. Sökningar, sparade artiklar och ämnesval stannar i webbläsaren."),
        ("Arkiv till ${fmt(archive.asOf)}", "Arkiv till ${fmt(archive.asOf)}${syncStatus}"),
    ]:
        script = script.replace(old, new)
    # Declare the indicator before the initial render.
    script = script.replace("const bundle=", "let syncStatus='';\nconst bundle=")
    script += """
if(location.protocol==='https:' && typeof AbortSignal.timeout==='function'){
 fetch('FEED_URL',{cache:'no-store',redirect:'error',mode:'cors',credentials:'omit',
   referrerPolicy:'no-referrer',signal:AbortSignal.timeout(9000)}).then(async r=>{
  if(!r.ok||Number(r.headers.get('Content-Length'))>20000000)throw Error();
  const text=await r.text();
  if(text.length>20000000)throw Error();
  const data=JSON.parse(text);
  syncStatus=' · Synkroniserat';
  applyArchive(data);
 }).catch(()=>{
  syncStatus=' · Lokal kopia';
  render();
  notify('Visar medföljande arkiv från '+fmt(archive.asOf));
 });
}
""".replace("FEED_URL", FEED)
    head = page[:start].replace(
        '<button class="bare" data-page="mail" id="subscribe"></button><span>Democrit · NewsAgent</span>',
        '<a class="textlink" href="/medicin.html">← Democrit AB</a>',
    ).replace(
        '<meta name="robots" content="noindex,nofollow">',
        '<link rel="icon" href="/assets/atom.png">\n<meta name="description" '
        'content="Kliniska studier och riktlinjer inom intensivvård, anestesi och akutsjukvård. Sök i Cybermed och spara ditt urval.">',
    )
    digest = base64.b64encode(hashlib.sha256(script.encode()).digest()).decode()
    csp = (f"default-src 'none'; script-src 'sha256-{digest}'; style-src 'unsafe-inline'; "
           f"img-src 'self' data:; connect-src {FEED}; base-uri 'none'; form-action 'none'; object-src 'none'")
    html = head.replace('<meta name="referrer"', f'<meta http-equiv="Content-Security-Policy" content="{csp}">\n<meta name="referrer"') + script + page[end:]
    forbidden = ('OPIVA', 'HSH', 'Mottagar', 'data-page="mail"', 'Nyhetsbrev', 'Cosmic',
                 '/state/', 'Region Halland', 'type="email"', 'mailto:', 'type="file"', 'EMAIL_MODE', 'SMTP')
    # One fixed editorial mailbox, already published by Democrit. No subscriber data.
    public_contact = "const contact='mailto:frank@democrit.org?subject=';"
    if script.count(public_contact) != 1:
        raise ValueError("Unexpected editorial contact")
    checked = html.replace(public_contact, "", 1)
    if (any(term.lower() in checked.lower() for term in forbidden) or 'recipient' in script.lower()
            or script.count("fetch(") != 1
            or html.count(FEED) != 2 or re.search(r"[\w.+-]+@[\w.-]+\.[a-zA-Z]+", checked)):
        raise ValueError("Unexpected content in public reader")
    return html


def build_public(destination):
    target = destination.resolve()
    if target.is_relative_to(ROOT / "state") or target.is_relative_to(WEB) or (target / "index.html").is_symlink():
        raise ValueError("Choose a separate build directory")
    with TemporaryDirectory() as path:
        build(Path(path))
        html = public_page((Path(path) / "index.html").read_text(encoding="utf-8"))
    target.mkdir(parents=True, exist_ok=True)
    (target / "index.html").write_text(html, encoding="utf-8", newline="\n")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--output", type=Path, required=True)
    build_public(cli.parse_args().output)
