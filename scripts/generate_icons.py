#!/usr/bin/env python3
"""Draft a knowledge graph's node style (<kg>.sgicons) from its snapshot, without an LLM.

It loads the snapshot into a temporary samyama server, reads the labels and
their properties, and gives each label:

  icon     a lucide name Samyama Insight can draw, from a table of concepts
           (country, drug, disease, gene, trial, ...) matched against the label;
  color    the colour of that concept, the same in every KG, so a drug is the
           same colour wherever it appears;
  caption  the property shown on the node: a name-like property that tells
           nodes apart, else the label's key.

The result is checked by PUT /api/icons on the same server, which refuses a
style with any invalid entry, and written as samyama.icons/1. A .sgicons file
is that JSON; there is nothing to convert.

    python3 scripts/generate_icons.py <snapshot.sgsnap> [--out <kg>.sgicons]
                                      [--existing <kg>.sgicons] [--icon-set nodeIcons.ts]
                                      [--samyama /path/to/samyama | --url http://host:port]

--existing keeps every label that file already styles and fills in the rest, so
re-running after labels are added never moves the others. Labels no concept
matches get the generic Tag icon and a free colour, and are listed: those are
the ones to review by hand. Then run queries/build.sh, which applies the style
with `samyama snapshot-icons --from`.

Standard library only. Needs samyama 1.20 or later, and curl on PATH.
"""
import argparse
import json
import os
import re
import sys
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from generate_questions import Server, q_ident  # noqa: E402

FORMAT = "samyama.icons/1"

# The icons Samyama Insight carries (ICON_SET in src/lib/nodeIcons.ts). A style
# naming any other icon keeps its colour, but Insight draws its default icon.
# --icon-set reads the current list from an Insight checkout instead.
ICON_SET = set("""
User UserRound UserSearch UserCog Users UsersRound Contact Baby GraduationCap Building Building2 Landmark
Factory Store Warehouse Hotel Church School Hospital Briefcase IdCard WalletCards ArrowLeftRight CreditCard
Receipt Banknote Coins PiggyBank TrendingUp TrendingDown DollarSign Percent ShoppingCart Package PackageCheck
Tag Ticket FileText File FileCheck FileWarning FileSearch Files FolderSearch FolderOpen Folder ClipboardList
ClipboardCheck BookOpen Book Newspaper Scroll Stamp Signature Shield ShieldAlert ShieldCheck Gavel Scale Siren
Lock KeyRound Fingerprint AlertTriangle Phone PhoneCall Mail MessageSquare Send Rss Radio Megaphone
MonitorSmartphone Monitor Smartphone Laptop Server Database HardDrive Cpu Network Wifi Globe Cloud Code
Terminal GitBranch GitCommitHorizontal Bug Puzzle Boxes Layers Container Webhook Key Binary Hash MapPin Map
Navigation Route Compass Flag Home Car Truck Bus Train Plane Ship Bike Fuel TrafficCone Activity HeartPulse
Stethoscope Pill Syringe Dna FlaskConical Microscope TestTube Brain Bone Eye Leaf TreePine Bird Fish Atom
Radiation Thermometer Calendar CalendarClock Clock Timer History Hourglass Gauge BarChart3 LineChart PieChart
Target Trophy Medal Award Star Flame Image Video Music Mic Camera Palette Shapes Circle Sparkles Lightbulb
Wrench Settings Filter Link2 Zap CircuitBoard Component Cog Snowflake Waves Fan BellRing HardHat Workflow
PowerOff RadioTower Wind Droplet Battery Plug Hammer Ruler Scan QrCode Barcode Forklift Antenna Recycle Sun
CloudRain Mountain Waypoints Milestone Split Blocks Grid3x3 ListTree Sigma Calculator Wallet HandCoins
Paperclip StickyNote ListOrdered UserCheck UserX Undo2 RefreshCw LifeBuoy Library ScrollText BookMarked List
CircleDollarSign TriangleAlert IndianRupee BadgeIndianRupee ReceiptIndianRupee BadgeCheck
""".split())

# Concept colours. One per concept family, the same in every KG.
PLACE, REGION = "#60a5fa", "#818cf8"
DRUG, THERAPY = "#fbbf24", "#e879f9"
DISEASE, ALERT = "#34d399", "#f87171"
GENE, TRIAL = "#f472b6", "#a78bfa"
MEASURE, ORG = "#22d3ee", "#fb923c"
TERM, DOC = "#94a3b8", "#2dd4bf"
PALETTE = [PLACE, REGION, DRUG, THERAPY, DISEASE, ALERT, GENE, TRIAL, MEASURE, ORG, TERM, DOC]

# Whole labels already styled in the biomedical KGs: the generator reproduces them.
BY_LABEL = {
    "adverseevent": (["TriangleAlert"], ALERT), "armgroup": (["Users"], REGION),
    "bioactivity": (["FlaskConical"], MEASURE), "clinicaltrial": (["FlaskConical"], TRIAL),
    "complex": (["Boxes"], ORG), "condition": (["Stethoscope"], DISEASE), "country": (["Globe"], PLACE),
    "demographicprofile": (["Users"], TRIAL), "disease": (["Bug", "HeartPulse"], DISEASE),
    "diseasereport": (["FileText"], ALERT), "drug": (["Pill"], DRUG),
    "emergencyresponse": (["Siren"], ALERT), "environmentalfactor": (["Leaf"], DISEASE),
    "gene": (["Dna"], GENE), "goterm": (["ListTree"], TERM), "healthindicator": (["Gauge"], MEASURE),
    "indication": (["Stethoscope"], DISEASE), "intervention": (["Syringe"], THERAPY),
    "meshdescriptor": (["Tag"], TERM), "nutritionindicator": (["Baby"], DRUG),
    "outcome": (["Target"], MEASURE), "pathway": (["Workflow"], TRIAL), "protein": (["Dna", "Atom"], GENE),
    "publication": (["BookOpen"], DOC), "reaction": (["Zap"], ALERT), "region": (["Map"], REGION),
    "sideeffect": (["Thermometer"], TERM), "site": (["MapPin"], PLACE),
    "socioeconomicindicator": (["Coins"], ORG), "sponsor": (["Building2"], ORG),
    "vaccinecoverage": (["Syringe"], DRUG), "waterresource": (["Droplet"], MEASURE),
}

# Words of a label, matched from its last word (the head noun: DiseaseReport is
# a report) to its first. Each: words, icons in order of preference, colour.
BY_WORD = [
    # places
    ("country nation", ["Globe"], PLACE), ("region continent area zone", ["Map"], REGION),
    ("site location city address facility", ["MapPin"], PLACE),
    ("hospital clinic", ["Hospital"], PLACE),
    # drugs and treatment
    ("drug medication medicine compound chemical substance molecule ingredient", ["Pill", "FlaskConical"], DRUG),
    ("vaccine vaccination immunization", ["Syringe"], DRUG),
    ("intervention treatment therapy procedure", ["Syringe", "Stethoscope"], THERAPY),
    ("dose dosage regimen", ["Pill"], THERAPY), ("device", ["Cpu"], THERAPY),
    # disease
    ("disease disorder illness infection", ["Bug", "HeartPulse"], DISEASE),
    ("condition indication diagnosis", ["Stethoscope"], DISEASE),
    ("phenotype symptom sign trait", ["Activity"], DISEASE),
    ("adverse event reaction toxicity", ["TriangleAlert"], ALERT), ("effect", ["Thermometer"], TERM),
    ("outbreak emergency alert", ["Siren"], ALERT), ("death mortality", ["Flame"], ALERT),
    # molecular biology
    ("gene allele locus transcript", ["Dna"], GENE), ("protein enzyme receptor antibody", ["Dna", "Atom"], GENE),
    ("variant mutation snp", ["GitBranch"], GENE), ("pathway", ["Workflow"], TRIAL),
    ("complex", ["Boxes"], ORG), ("cell", ["Microscope"], GENE), ("tissue anatomy organ", ["Bone"], GENE),
    ("organism species taxon strain", ["Bird", "TreePine"], DISEASE),
    # studies
    ("trial study", ["FlaskConical"], TRIAL), ("arm group cohort", ["Users"], REGION),
    ("assay bioactivity experiment", ["TestTube", "FlaskConical"], MEASURE),
    ("outcome endpoint target", ["Target"], MEASURE),
    ("measurement observation lab result", ["Ruler", "Eye"], MEASURE),
    ("indicator metric statistic score rate", ["Gauge", "BarChart3"], MEASURE),
    ("coverage", ["Percent"], DRUG),
    # people and organisations
    ("patient person subject participant", ["User"], REGION),
    ("population demographic", ["Users"], TRIAL),
    ("author investigator physician doctor", ["UserRound"], REGION),
    ("sponsor organization organisation company institution", ["Building2"], ORG),
    ("payer insurance", ["Shield"], ORG), ("socioeconomic income cost price", ["Coins"], ORG),
    # literature and vocabularies
    ("publication article paper citation", ["BookOpen"], DOC), ("journal", ["Newspaper"], DOC),
    ("report document record", ["FileText"], ALERT),
    ("term concept descriptor ontology code class category", ["Tag", "ListTree"], TERM),
    ("source dataset database", ["Database"], DOC),
    # environment and time
    ("environment environmental climate", ["Leaf"], DISEASE), ("water", ["Droplet"], MEASURE),
    ("nutrition food diet", ["Baby"], DRUG), ("year date period visit", ["Calendar"], TERM),
]
WORD_TABLE = {w: (icons, colour) for ws, icons, colour in BY_WORD for w in ws.split()}

SAMPLE = 2000     # nodes per label read to choose a caption
NAME_LIKE = re.compile(r"^(name|title|term|label|measure|description|.+_name)$", re.I)
ID_LIKE = re.compile(r"(^|_)(id|key|uuid|code)$|^id$", re.I)
GENERIC = "Tag"   # Insight's own icon for a label it has no mapping for


def norm(s):
    return re.sub(r"[^a-z0-9]", "", s.lower())


def label_words(label):
    parts = re.findall(r"[A-Z]+(?=[A-Z][a-z])|[A-Z]?[a-z]+|[A-Z]+|\d+", label)
    return [p.lower() for p in parts]


def concept(label):
    """(icons, colour, why) for a label, or None when nothing matches."""
    if norm(label) in BY_LABEL:
        icons, colour = BY_LABEL[norm(label)]
        return icons, colour, "label"
    ws = label_words(label)
    for w in reversed(ws):
        for cand in (w, w[:-1] if w.endswith("s") else None):
            if cand and cand in WORD_TABLE:
                icons, colour = WORD_TABLE[cand]
                return icons, colour, f"word '{cand}'"
    return None


def captions(srv, labels):
    """The property each label is captioned with, from a sample of its nodes.

    In order: a name-like property (name, title, *_name ...) of at most 80
    characters; an identifier people know (nct_id, pmid, iso_code), not a bare id;
    a short readable text; a longer name-like property; the bare id; none. Values need not be unique: a caption is read, not joined on.
    """
    out = {}
    for label in labels:
        rows = srv.rows(f"MATCH (n:{q_ident(label)}) WITH n LIMIT {SAMPLE} RETURN properties(n) AS p")
        sample = [r[0] for r in rows]
        n = max(len(sample), 1)
        stats = {}
        for p in sorted({k for s in sample for k in s}):
            vals = [s[p] for s in sample if s.get(p) not in (None, "")]
            if len(vals) < 0.8 * n or not all(isinstance(v, (str, int)) and not isinstance(v, bool) for v in vals):
                continue
            text = [str(v) for v in vals]
            stats[p] = {"str": all(isinstance(v, str) for v in vals), "len": sum(map(len, text)) / len(text),
                        "unique": len(set(text)) / len(text)}
        def tier(p):
            i = stats[p]
            if i["str"] and NAME_LIKE.match(p) and i["len"] <= 80:
                return 0
            if ID_LIKE.search(p) and i["unique"] > 0.99 and p.lower() not in ("id", "_key", "uuid") and i["len"] <= 30:
                return 1
            if i["str"] and not ID_LIKE.search(p) and i["len"] <= 40:
                return 2
            if i["str"] and NAME_LIKE.match(p):
                return 3
            if p.lower() in ("id", "_key") and i["unique"] > 0.99:
                return 4
            return None
        ranked = sorted((t, -stats[p]["unique"], p) for p in stats if (t := tier(p)) is not None)
        out[label] = ranked[0][2] if ranked else None
    return out


def read_icon_set(path):
    src = open(path).read()
    m = re.search(r"ICON_SET[^=]*=\s*\{([^}]*)\}", src)
    if not m:
        sys.exit(f"no ICON_SET in {path}")
    return {n.strip() for n in m.group(1).split(",") if n.strip()}


def build(labels, caption_of, existing, icon_set):
    nodes, notes, used = {}, {}, set()
    for label in labels:   # entries kept from --existing first, so new labels avoid their icons
        if label in existing:
            nodes[label] = existing[label]
            used.add((existing[label].get("icon"), existing[label].get("color")))
            notes[label] = "kept from --existing"
    taken_colours = {n.get("color") for n in nodes.values()}
    for label in labels:
        if label in nodes:
            continue
        caption = caption_of[label]
        c = concept(label)
        if c:
            icons, colour, why = c
            icons = [i for i in icons if i in icon_set] or [GENERIC]
            # same concept twice in one KG (Drug and Medication): next icon if there is one
            icon = next((i for i in icons if (f"lucide:{i}", colour) not in used), icons[0])
            if (f"lucide:{icon}", colour) in used:
                why += "; same icon and colour as another label"
        else:
            icon, why = GENERIC, "no concept matched: review"
            colour = next((p for p in PALETTE if p not in taken_colours), PALETTE[sum(map(ord, label)) % len(PALETTE)])
        entry = {"icon": f"lucide:{icon}", "color": colour}
        if caption:
            entry["caption"] = caption
        nodes[label] = entry
        used.add((entry["icon"], colour))
        taken_colours.add(colour)
        notes[label] = why
    return {"format": FORMAT, "nodes": {l: nodes[l] for l in sorted(nodes)}, "edges": {}}, notes


def check(srv, style):
    """PUT the style on the server: it refuses any invalid entry. Returns the report."""
    req = urllib.request.Request(srv.url + "/api/icons", data=json.dumps(style).encode(), method="PUT",
                                 headers={"content-type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.load(r).get("icons") or {}
    except urllib.error.HTTPError as e:
        body = json.loads(e.read() or b"{}")
        sys.exit(f"the server refused the style: {json.dumps(body, indent=2)}")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("snapshot")
    ap.add_argument("--out", help="default: <snapshot name>.sgicons")
    ap.add_argument("--existing", help="a .sgicons whose entries are kept")
    ap.add_argument("--icon-set", help="Insight's src/lib/nodeIcons.ts, to read its current ICON_SET")
    ap.add_argument("--samyama", help="samyama binary (default: samyama on PATH)")
    ap.add_argument("--url", help="use a running server that already has the snapshot loaded")
    args = ap.parse_args()

    out = args.out or os.path.basename(args.snapshot).split(".")[0] + ".sgicons"
    icon_set = read_icon_set(args.icon_set) if args.icon_set else ICON_SET
    existing = json.load(open(args.existing)).get("nodes", {}) if args.existing else {}
    missing = sorted(({i for icons, _ in BY_LABEL.values() for i in icons} |
                      {i for _, icons, _ in BY_WORD for i in icons}) - icon_set)
    if missing:
        print(f"note: not in the icon set, skipped: {', '.join(missing)}", file=sys.stderr)

    srv = Server(args.url, args.samyama)
    try:
        if not args.url:
            print(f"loading {args.snapshot} ...", file=sys.stderr)
            srv.load(args.snapshot)
        labels = sorted(l for (l,) in srv.rows("MATCH (n) RETURN DISTINCT labels(n)[0] AS l") if l)
        style, notes = build(labels, captions(srv, [l for l in labels if l not in existing]), existing, icon_set)
        report = check(srv, style) if not args.url else None
    finally:
        srv.close()

    with open(out, "w") as f:
        json.dump(style, f, indent=2, ensure_ascii=False)
        f.write("\n")

    for label, e in style["nodes"].items():
        print(f"  {label:24} {e['icon']:22} {e['color']}  caption={e.get('caption')}  ({notes[label]})",
              file=sys.stderr)
    review = [l for l, n in notes.items() if "review" in n or "same icon" in n]
    print(f"wrote {out}: {len(style['nodes'])} labels" +
          (f", checked by the server ({report.get('styled')} styled, {len(report.get('unstyled', []))} unstyled)"
           if report else "") +
          (f"; review: {', '.join(review)}" if review else ""), file=sys.stderr)
    print("Then run queries/build.sh, which applies it with samyama snapshot-icons --from.", file=sys.stderr)


if __name__ == "__main__":
    main()
