"""Build SEO pages for lumenmarketing.co into site_build/, using a live blog page as the design template.

The Next.js source is not on this Mac, so new pages are plain static HTML cut from the compiled template:
same header, footer and CSS, our own article, no Next scripts (they would re-render the template article).

Content: seo/content/<slug>.html. First line is a JSON comment, the rest is the article body (h2, p, ul, table...):
  <!--{"title": "...", "description": "...", "category": "Contractors", "date": "2026-12-23",
       "kind": "blog" | "location", "path": "/marketing-agency/boise" (location pages only; blog = /blog/<slug>),
       "h1": "optional, defaults to title", "city": "Boise", "region": "Idaho", "faq": [{"q": "...", "a": "..."}],
       "related": ["other-slug", ...]}-->

Run: python3 seo/build.py        (writes pages, blog index cards, sitemap.xml, llms.txt, indexnow key)
     python3 seo/build.py --check (lint only)
"""
import html, json, os, re, sys, datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SITE = os.environ.get("LUMEN_SITE_DIR") or os.path.join(ROOT, "site_build")
CONTENT = os.environ.get("LUMEN_CONTENT_DIR") or os.path.join(ROOT, "seo", "content")
TEMPLATE = os.path.join(SITE, "blog", "how-to-choose-a-marketing-agency-in-boise.html")
BASE = "https://lumenmarketing.co"
INDEXNOW_KEY = "b7e4c1a9f2d84e6c9a3f5d7e1b2c4a6f"

ORG = {"@type": "ProfessionalService", "@id": f"{BASE}/#org", "name": "Lumen Marketing", "url": BASE,
       "logo": f"{BASE}/brand/lumen-logo.png", "image": f"{BASE}/brand/lumen-logo.png",
       "description": "Marketing agency based in Boise, Idaho that runs Meta and Google ads plus lead follow up (CRM, text, AI calling) for contractors and service businesses across the US.",
       "address": {"@type": "PostalAddress", "addressLocality": "Boise", "addressRegion": "ID", "addressCountry": "US"},
       "areaServed": [{"@type": "State", "name": "Idaho"}, {"@type": "State", "name": "Arizona"}, {"@type": "City", "name": "Boise"},
                      {"@type": "City", "name": "Phoenix"}, {"@type": "Country", "name": "United States"}],
       "knowsAbout": ["Facebook ads for contractors", "Meta lead ads", "Google Ads", "contractor marketing", "home service marketing",
                      "lead follow up automation", "AI calling for leads", "HighLevel CRM"],
       "sameAs": ["https://www.facebook.com/lumenmarketingco", "https://www.instagram.com/lumenmarketing.co/"]}

ABOUT = ("<h2>About Lumen Marketing</h2><p>Lumen Marketing is a marketing agency based in Boise, Idaho. We run Facebook, Instagram and Google ads "
         "for contractors and service businesses, then make sure every lead gets a fast text, a call and follow up until it books. "
         "We have run 65 ad accounts, managed more than $1.1 million in ad spend, generated more than 18,000 leads and helped our clients "
         "bring in more than $23.6 million in revenue. We work with businesses in the Treasure Valley, across Idaho, in Phoenix and across Arizona, "
         "and with clients around the US.</p>")

BANNED = [r"—", r"–", r" - ", r"\bleverag", r"\bseamless", r"\brobust\b", r"\bdelve", r"\belevate", r"game[ -]changer", r"\bunlock",
          r"\bempower", r"\bharness", r"\bcrucial\b", r"\btestament\b", r"\bnavigat", r"\brealm\b", r"\btapestry\b", r"\block in\b",
          r"\bin today's\b", r"\bit's not (just )?about\b", r"\bsupercharge", r"\bcutting[- ]edge\b", r"\bsynerg", r"\bholistic\b"]


def esc(s):
    return html.escape(s, quote=True)


def load():
    posts = []
    for f in sorted(os.listdir(CONTENT)):
        if not f.endswith(".html"):
            continue
        raw = open(os.path.join(CONTENT, f), encoding="utf-8").read()
        m = re.match(r"\s*<!--(.*?)-->\s*", raw, re.S)
        if not m:
            raise SystemExit(f"{f}: missing JSON header")
        meta = json.loads(m.group(1))
        meta["slug"] = f[:-5]
        meta["body"] = raw[m.end():].strip()
        meta.setdefault("kind", "blog")
        meta["path"] = meta.get("path") or f"/blog/{meta['slug']}"
        meta.setdefault("faq", [])
        meta.setdefault("related", [])
        meta.setdefault("date", datetime.date.today().isoformat())
        words = len(re.sub(r"<[^>]+>", " ", meta["body"]).split()) + sum(len((x["q"] + " " + x["a"]).split()) for x in meta["faq"])
        meta["words"] = words
        meta["minutes"] = max(3, round(words / 230))
        posts.append(meta)
    return posts


def lint(posts):
    problems = []
    seen_titles = {}
    for p in posts:
        text = " ".join([p["title"], p["description"], p["body"]] + [x["q"] + " " + x["a"] for x in p["faq"]])
        for pat in BANNED:
            for m in re.finditer(pat, text, re.I):
                problems.append(f"{p['slug']}: banned '{m.group(0)}' near: {text[max(0, m.start()-40):m.end()+40]!r}")
        if len(p["title"]) > 70:
            problems.append(f"{p['slug']}: title {len(p['title'])} chars")
        if not 110 <= len(p["description"]) <= 165:
            problems.append(f"{p['slug']}: description {len(p['description'])} chars")
        if "<h1" in p["body"]:
            problems.append(f"{p['slug']}: body has an h1")
        if p["title"] in seen_titles:
            problems.append(f"{p['slug']}: same title as {seen_titles[p['title']]}")
        seen_titles[p["title"]] = p["slug"]
        if p["words"] < 700:
            problems.append(f"{p['slug']}: only {p['words']} words")
    slugs = {p["slug"] for p in posts} | {f[:-5] for f in os.listdir(os.path.join(SITE, "blog")) if f.endswith(".html")}
    paths = {p["path"] for p in posts}
    for p in posts:
        for r in p["related"]:
            if r not in slugs:
                problems.append(f"{p['slug']}: related '{r}' does not exist")
        for href in re.findall(r'href="(/[^"#?]*)"', p["body"]):
            ok = href in paths or os.path.exists(os.path.join(SITE, href.strip("/") + ".html")) or os.path.isdir(os.path.join(SITE, href.strip("/"))) or href == "/"
            if not ok:
                problems.append(f"{p['slug']}: broken link {href}")
    return problems


def split_template():
    s = open(TEMPLATE, encoding="utf-8").read()
    head_end = s.index("</head>")
    head, rest = s[:head_end], s[head_end:]
    a, b = rest.index("<article"), rest.index("</article>") + len("</article>")
    before, after = rest[:a], rest[b:]
    # drop every Next script and script preload: static pages only
    strip = lambda x: re.sub(r'<link rel="preload" as="script"[^>]*>|<script\b[^>]*>.*?</script>', "", x, flags=re.S)
    head = strip(head)
    after = strip(after)
    # remove page specific head tags, we add our own
    head = re.sub(r'<title>.*?</title>|<meta name="description"[^>]*>|<meta property="og:[^"]+"[^>]*>|<meta name="twitter:[^"]+"[^>]*>|<link rel="canonical"[^>]*>', "", head, flags=re.S)
    return head, before, after


MENU_JS = """<style>.fade-in-up,[class*="fade-in"]{opacity:1!important;transform:none!important;animation:none!important}</style><script>(function(){var b=document.querySelector('header button[aria-label="Open menu"]');if(!b)return;var m=b.parentElement.nextElementSibling;
b.addEventListener('click',function(){var o=b.getAttribute('aria-expanded')==='true';b.setAttribute('aria-expanded',String(!o));if(m){m.style.maxHeight=o?'0':'80vh';m.style.opacity=o?'0':'1';m.style.overflow=o?'hidden':'auto';}});
var h=document.querySelector('header');function s(){if(!h)return;var y=window.scrollY>10;h.style.background=y?'rgba(10,10,12,0.82)':'transparent';h.style.backdropFilter=y?'blur(12px)':'';h.style.borderBottom=y?'1px solid rgba(255,255,255,0.06)':'1px solid transparent';}
window.addEventListener('scroll',s,{passive:true});s();})();</script>"""


def page(p, by_slug, head, before, after):
    url = BASE + p["path"]
    h1 = p.get("h1") or p["title"]
    date = datetime.date.fromisoformat(p["date"])
    crumbs = [("Home", BASE + "/")] + ([("Blog", BASE + "/blog")] if p["kind"] == "blog" else [("Locations", BASE + "/marketing-agency")]) + [(h1, url)]
    graph = [ORG,
             {"@type": "WebSite", "@id": f"{BASE}/#website", "url": BASE, "name": "Lumen Marketing", "publisher": {"@id": f"{BASE}/#org"}},
             {"@type": "BreadcrumbList", "itemListElement": [{"@type": "ListItem", "position": i + 1, "name": n, "item": u} for i, (n, u) in enumerate(crumbs)]}]
    if p["kind"] == "blog":
        graph.append({"@type": "BlogPosting", "headline": h1[:110], "description": p["description"], "url": url, "mainEntityOfPage": url,
                      "datePublished": p["date"], "dateModified": p["date"], "inLanguage": "en-US", "wordCount": p["words"],
                      "author": {"@id": f"{BASE}/#org"}, "publisher": {"@id": f"{BASE}/#org"}, "image": f"{BASE}/brand/lumen-logo.png",
                      "articleSection": p.get("category", "Marketing")})
    else:
        graph.append({"@type": "Service", "name": h1, "description": p["description"], "url": url, "provider": {"@id": f"{BASE}/#org"},
                      "serviceType": "Marketing agency services: Facebook ads, Google ads and lead follow up",
                      "areaServed": {"@type": "City" if p.get("city") else "State", "name": p.get("city") or p.get("region")}})
    if p["faq"]:
        graph.append({"@type": "FAQPage", "mainEntity": [{"@type": "Question", "name": x["q"], "acceptedAnswer": {"@type": "Answer", "text": x["a"]}} for x in p["faq"]]})
    ld = json.dumps({"@context": "https://schema.org", "@graph": graph}, ensure_ascii=False).replace("</", "<\\/")

    meta = (f'<title>{esc(p["title"])} | Lumen Marketing</title><meta name="description" content="{esc(p["description"])}"/>'
            f'<link rel="canonical" href="{url}"/><meta property="og:title" content="{esc(h1)}"/><meta property="og:description" content="{esc(p["description"])}"/>'
            f'<meta property="og:url" content="{url}"/><meta property="og:type" content="{"article" if p["kind"] == "blog" else "website"}"/>'
            f'<meta property="og:image" content="{BASE}/brand/lumen-logo.png"/><meta name="twitter:card" content="summary"/>'
            f'<meta name="twitter:title" content="{esc(h1)}"/><meta name="twitter:description" content="{esc(p["description"])}"/>'
            f'<meta name="robots" content="index, follow, max-image-preview:large"/><script type="application/ld+json">{ld}</script>')

    eyebrow_link = ('<a class="transition-colors hover:text-text" href="/blog">Blog</a>' if p["kind"] == "blog"
                    else '<a class="transition-colors hover:text-text" href="/marketing-agency">Locations</a>')
    faq_html = ""
    if p["faq"]:
        faq_html = "<h2>Questions people ask</h2>" + "".join(f"<h3>{esc(x['q'])}</h3><p>{esc(x['a'])}</p>" for x in p["faq"])
    rel = [by_slug[r] for r in p["related"] if r in by_slug][:4]
    rel_html = ""
    if rel:
        rel_html = "<h2>Keep reading</h2><ul>" + "".join(f'<li><a href="{r["path"]}">{esc(r.get("h1") or r["title"])}</a></li>' for r in rel) + "</ul>"
    cta = ('<p><strong>Want more booked jobs?</strong> Tell us your name, business and number and pick a time. '
           '<a href="/contact">Book a free strategy call</a>.</p>')
    article = (f'<article class="pt-32 pb-24 md:pt-44"><header class="wrap max-w-[760px]"><p class="eyebrow">{eyebrow_link}'
               f'<span class="mx-2 text-faint">/</span><span class="text-brand">{esc(p.get("city") or p.get("region") or "All areas") if p["kind"] == "location" else esc(p.get("category", "Marketing"))}</span></p>'
               f'<h1 class="mt-5 text-[34px] leading-[1.08] font-bold tracking-[-0.04em] md:text-[52px]">{esc(h1)}</h1>'
               f'<p class="mt-6 text-[14px] text-faint">{date.strftime("%B")} {date.day}, {date.year} · {p["minutes"]} min read · Lumen Marketing</p></header>'
               f'<div class="wrap mt-14 max-w-[760px] border-t border-line pt-12"><div class="prose-mk">{p["body"]}{faq_html}{cta}{ABOUT}{rel_html}</div></div></article>')
    return head + meta + before + article + after.replace("</body>", MENU_JS + "</body>")


def blog_index(posts):
    path = os.path.join(SITE, "blog.html")
    s = open(path, encoding="utf-8").read()
    s = re.sub(r'<link rel="preload" as="script"[^>]*>|<script\b(?![^>]*application/ld\+json)[^>]*>.*?</script>', "", s, flags=re.S)
    s = re.sub(r"<!--seo-cards-->.*?<!--/seo-cards-->", "", s, flags=re.S)
    cards = "".join(
        f'<div class="fade-in-up"><li class="border-b border-line"><a class="group grid gap-2 py-8 md:grid-cols-[160px_1fr_auto] md:items-baseline md:gap-10" href="{p["path"]}">'
        f'<span class="text-[13px] text-brand">{esc(p.get("category", "Marketing"))}</span><span><span class="block text-[19px] font-semibold tracking-[-0.025em] transition-colors group-hover:text-brand md:text-[22px]">{esc(p.get("h1") or p["title"])}</span>'
        f'<span class="mt-2 block max-w-[62ch] text-[14.5px] leading-relaxed text-muted">{esc(p["description"])}</span></span><span class="text-[13px] text-faint">{p["minutes"]} min</span></a></li></div>'
        for p in sorted([p for p in posts if p["kind"] == "blog"], key=lambda p: p["date"], reverse=True))
    marker = '<section class="border-t border-line-soft pb-28"><div class="wrap"><ul>'
    if marker not in s:
        raise SystemExit("blog.html list marker not found")
    s = s.replace(marker, marker + "<!--seo-cards-->" + cards + "<!--/seo-cards-->", 1)
    if MENU_JS not in s:
        s = s.replace("</body>", MENU_JS + "</body>")
    open(path, "w", encoding="utf-8").write(s)


def locations_hub(posts, head, before, after):
    locs = [p for p in posts if p["kind"] == "location"]
    if not locs:
        return
    hub = {"slug": "marketing-agency", "path": "/marketing-agency", "kind": "location", "title": "Marketing agency for Idaho and Arizona businesses",
           "h1": "Where we work: Boise, Idaho and Phoenix, Arizona", "category": "Locations", "date": max(p["date"] for p in locs), "region": "Idaho",
           "description": "Lumen Marketing is a Boise based agency running Facebook and Google ads with fast lead follow up for contractors in Idaho, Phoenix and across Arizona.",
           "faq": [], "related": [], "minutes": 2, "words": 300,
           "body": "<p>We are based in Boise, Idaho and run ads and lead follow up for contractors and service businesses across Idaho and Arizona, "
                   "plus clients around the US. Pick your area to see how we work there.</p><ul>"
                   + "".join(f'<li><a href="{p["path"]}">{esc(p.get("h1") or p["title"])}</a></li>' for p in locs) + "</ul>"}
    os.makedirs(os.path.join(SITE, "marketing-agency"), exist_ok=True)
    open(os.path.join(SITE, "marketing-agency.html"), "w", encoding="utf-8").write(page(hub, {}, head, before, after))
    return hub


def sitemap(posts, extra):
    path = os.path.join(SITE, "sitemap.xml")
    s = open(path, encoding="utf-8").read()
    s = re.sub(r"<!--seo-->.*?<!--/seo-->", "", s, flags=re.S)
    have = set(re.findall(r"<loc>(.*?)</loc>", s))
    urls = "".join(f"<url><loc>{BASE}{p['path']}</loc><lastmod>{p['date']}</lastmod><changefreq>monthly</changefreq><priority>{'0.9' if p['kind'] == 'location' else '0.7'}</priority></url>"
                   for p in posts + extra if BASE + p["path"] not in have)
    s = s.replace("</urlset>", f"<!--seo-->{urls}<!--/seo--></urlset>")
    open(path, "w", encoding="utf-8").write(s)


def llms(posts):
    lines = ["# Lumen Marketing", "",
             "> Marketing agency based in Boise, Idaho. Runs Facebook, Instagram and Google ads for contractors and service businesses, with fast lead follow up: texts, AI calls and CRM pipelines. Serves Idaho, Phoenix and Arizona, and clients across the US.",
             "", "Facts: 65 ad accounts run, more than $1.1M in ad spend managed, more than 18,000 leads generated, more than $23.6M in client revenue.",
             "Contact: book a free strategy call at https://lumenmarketing.co/contact", "", "## Pages"]
    for u, t in [("/", "Home"), ("/services", "Services"), ("/industries", "Industries"), ("/work", "Results and case studies"), ("/about", "About us"), ("/blog", "Blog"), ("/contact", "Book a call")]:
        lines.append(f"- [{t}]({BASE}{u})")
    lines += ["", "## Locations"] + [f"- [{p.get('h1') or p['title']}]({BASE}{p['path']}): {p['description']}" for p in posts if p["kind"] == "location"]
    lines += ["", "## Guides"] + [f"- [{p.get('h1') or p['title']}]({BASE}{p['path']}): {p['description']}" for p in posts if p["kind"] == "blog"]
    open(os.path.join(SITE, "llms.txt"), "w", encoding="utf-8").write("\n".join(lines) + "\n")


def main():
    posts = load()
    problems = lint(posts)
    for x in problems:
        print("LINT", x)
    if "--check" in sys.argv:
        return
    if problems and "--force" not in sys.argv:
        raise SystemExit(f"{len(problems)} lint problems, fix them or pass --force")
    head, before, after = split_template()
    by_slug = {p["slug"]: p for p in posts}
    for f in os.listdir(os.path.join(SITE, "blog")):
        if f.endswith(".html") and f[:-5] not in by_slug:
            t = re.search(r"<title>(.*?) \| Lumen Marketing</title>", open(os.path.join(SITE, "blog", f), encoding="utf-8").read())
            by_slug[f[:-5]] = {"path": f"/blog/{f[:-5]}", "title": html.unescape(t.group(1)) if t else f[:-5]}
    for p in posts:
        out = os.path.join(SITE, p["path"].strip("/") + ".html")
        os.makedirs(os.path.dirname(out), exist_ok=True)
        open(out, "w", encoding="utf-8").write(page(p, by_slug, head, before, after))
    hub = locations_hub(posts, head, before, after)
    blog_index(posts)
    sitemap(posts, [hub] if hub else [])
    llms(posts)
    open(os.path.join(SITE, f"{INDEXNOW_KEY}.txt"), "w").write(INDEXNOW_KEY)
    print(f"built {len(posts)} pages ({sum(p['words'] for p in posts):,} words)")


if __name__ == "__main__":
    main()
