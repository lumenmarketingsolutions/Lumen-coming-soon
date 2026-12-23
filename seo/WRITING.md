# How to write a Lumen SEO page

Files go in `seo/content/<slug>.html`. Check your files with `python3 seo/build.py --check` (prints lint problems for every file; fix the ones in YOUR files). Do not run the build without --check, do not touch site_build, do not commit.

## File format
First line is a JSON comment, then the article body (no h1, no html/head/body tags):

```
<!--{"title": "Facebook ads for landscapers: how to get booked jobs, not just leads", "h1": "optional longer H1", "description": "120 to 160 characters, plain, says what the reader gets.", "category": "Contractors", "date": "2026-12-23", "kind": "blog", "faq": [{"q": "How much should a landscaper spend on Facebook ads?", "a": "Two to four plain sentences."}], "related": ["slug-1", "slug-2", "slug-3"]}-->
<p>Answer first...</p>
<h2>...</h2>
```

- `kind`: "blog" (URL /blog/<slug>) or "location" (then also give "path": "/marketing-agency/<x>", "city" and/or "region").
- `title` under 70 characters. `description` 120 to 160 characters. Both unique.
- `category`: one of Contractors, Lead follow up, Strategy, Phoenix, Arizona, Boise, Idaho, Locations.
- `related`: 3 or 4 slugs from the master list in PLAN.md (or existing posts listed there).
- `faq`: 4 to 6 questions written the way people type them into ChatGPT or Google. The build renders them on the page and as FAQ schema, so do not repeat them in the body.
- The build adds the CTA, an "About Lumen Marketing" box and the related links. Do not write those yourself.

## Shape of every page
1. **Answer first**: the first paragraph answers the title's question in 2 to 3 sentences that make sense quoted alone (AI assistants quote this).
2. H2s phrased the way people ask (questions or plain statements). H3s where useful.
3. At least one HTML `<table>` (comparison, checklist, budget math, season calendar) or a real checklist `<ul>`.
4. A worked example with math the reader can follow. Label made up examples clearly: "Example numbers, to show the math:".
5. Internal links in the body to 3 to 6 other pages from PLAN.md, with descriptive anchor text (`<a href="/blog/slug">facebook ads for roofers</a>`). Link to `/contact` once near the end in a natural sentence. You can also link to /services/paid-ads, /services/ai-agents, /services/sms-email, /services/crm, /work, /industries.
6. Length: blog 1,200 to 1,800 words. Location pages 1,000 to 1,500 words.

## Voice (Kendall's standard, enforced by lint)
- Plain, specific, human. Contractor language: jobs, estimates, crews, the calendar, slow season, callbacks, tire kickers. Write like a sharp owner talking to another owner.
- "We" for Lumen. Never name people.
- NO em dashes or en dashes, and no " - " used as a dash. Use commas, periods or parentheses.
- No staccato fragment lists ("Fast. Simple. Proven."). No "it's not X, it's Y". No hype.
- Banned words: leverage, seamless, robust, delve, elevate, game changer, unlock, empower, harness, crucial, testament, navigate, realm, tapestry, landscape (as a metaphor; the trade "landscaping/landscaper/landscape company" is fine), cutting edge, synergy, holistic, supercharge, "in today's", "lock in".

## Facts: what we can say about Lumen (nothing else)
- Lumen Marketing is based in Boise, Idaho. We work with contractors and service businesses in Idaho, Phoenix and across Arizona, and clients around the US. We do NOT have an office in Arizona: say we work with Phoenix businesses, never that we are located there.
- What we do: Facebook and Instagram ads (Meta lead forms and landing pages), Google ads, and the follow up after the lead: an instant text, an AI phone call within about a minute, CRM pipeline in HighLevel, reminders, and tracking each lead to a booked job.
- Our numbers (from our homepage, use as written): 65 ad accounts run, more than $1.1 million in ad spend managed, more than 18,000 leads generated, more than $23.6 million in revenue for our clients. One home services client did $290K in revenue in 82 days.
- Our founder grew up in landscaping (his dad did it his whole life) and ran his own landscape company before starting the agency. You can say "we've run a landscape company ourselves". No names.
- Never invent clients, testimonials, reviews, quotes, case studies, awards, rankings or percentages. Never claim #1 or "best". Never guarantee results.

## Facts about the world
- No made up statistics. If you want an industry number (costs, seasons, licensing rules, climate), find it with WebSearch from a credible source (government site, trade association, Meta/Google help pages, established publication) and name the source in the sentence ("According to the Arizona Registrar of Contractors..."). If you can't confirm it, write around it.
- Legal and licensing claims (Arizona ROC, Idaho contractor registration, TCPA, A2P 10DLC) must be checked on the official site before you write them. Add "(check the current rule on the official site)" where rules change.
- Local details (climate, seasons, neighborhoods, growth) should be real and specific enough that the page could only be about that place. That is what keeps location pages from being thin copies.
