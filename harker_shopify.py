"""Add Harker Outdoors leads to the Shopify customer list (email marketing).

Used by the /harker/contact endpoint (every website inquiry) and by the
one-off backfill script. Needs HARKER_SHOPIFY_DOMAIN, HARKER_SHOPIFY_CLIENT_ID,
HARKER_SHOPIFY_CLIENT_SECRET with the write_customers scope.

Rules:
- New email -> create customer, subscribed to email marketing, tagged.
- Existing customer -> add tags; subscribe only if they were never subscribed.
  Anyone who UNSUBSCRIBED stays unsubscribed.
"""
import os, re, time, threading, requests

API_VERSION = "2025-10"
_token = {"value": None, "expires": 0}
_lock = threading.Lock()


def _env(k):
    return os.environ.get(k, "").strip()


def configured():
    return all(_env(k) for k in ("HARKER_SHOPIFY_DOMAIN", "HARKER_SHOPIFY_CLIENT_ID", "HARKER_SHOPIFY_CLIENT_SECRET"))


def _get_token():
    with _lock:
        if _token["value"] and time.time() < _token["expires"]:
            return _token["value"]
        r = requests.post(
            f"https://{_env('HARKER_SHOPIFY_DOMAIN')}/admin/oauth/access_token",
            json={"client_id": _env("HARKER_SHOPIFY_CLIENT_ID"),
                  "client_secret": _env("HARKER_SHOPIFY_CLIENT_SECRET"),
                  "grant_type": "client_credentials"},
            timeout=20,
        )
        r.raise_for_status()
        d = r.json()
        _token["value"] = d["access_token"]
        _token["expires"] = time.time() + int(d.get("expires_in", 86399)) - 600
        return _token["value"]


def _gql(query, variables=None):
    r = requests.post(
        f"https://{_env('HARKER_SHOPIFY_DOMAIN')}/admin/api/{API_VERSION}/graphql.json",
        headers={"X-Shopify-Access-Token": _get_token()},
        json={"query": query, "variables": variables or {}},
        timeout=30,
    )
    r.raise_for_status()
    d = r.json()
    if d.get("errors"):
        raise RuntimeError(str(d["errors"])[:500])
    return d["data"]


def _phone(p):
    digits = re.sub(r"\D", "", p or "")
    if len(digits) == 10:
        return "+1" + digits
    if len(digits) == 11 and digits.startswith("1"):
        return "+" + digits
    return None


def _split_name(name):
    parts = (name or "").strip().split()
    if not parts:
        return "", ""
    return parts[0].title(), " ".join(parts[1:]).title()


def upsert_lead(email, name="", phone="", tags=("Website Inquiry",), note=""):
    """Returns 'created', 'updated', 'subscribed', 'kept_unsubscribed' or raises."""
    email = (email or "").strip().lower()
    if not re.match(r"^[^@\s]+@[^@\s]+\.[A-Za-z]{2,}$", email):
        return "skipped_bad_email"
    tags = [t for t in tags if t]

    found = _gql(
        """query($q:String!){customers(first:1,query:$q){nodes{id emailMarketingConsent{marketingState}}}}""",
        {"q": f"email:{email}"},
    )["customers"]["nodes"]

    if not found:
        first, last = _split_name(name)
        inp = {
            "email": email,
            "firstName": first or None,
            "lastName": last or None,
            "tags": tags,
            "note": note or None,
            "emailMarketingConsent": {"marketingState": "SUBSCRIBED", "marketingOptInLevel": "SINGLE_OPT_IN"},
        }
        ph = _phone(phone)
        if ph:
            inp["phone"] = ph
        q = """mutation($i:CustomerInput!){customerCreate(input:$i){customer{id} userErrors{field message}}}"""
        res = _gql(q, {"i": {k: v for k, v in inp.items() if v is not None}})["customerCreate"]
        if res["userErrors"] and "phone" in inp:
            # Phone invalid or already used by another customer: keep the lead, drop the phone.
            inp.pop("phone")
            res = _gql(q, {"i": {k: v for k, v in inp.items() if v is not None}})["customerCreate"]
        if res["userErrors"]:
            raise RuntimeError(f"customerCreate {email}: {res['userErrors']}")
        return "created"

    cid = found[0]["id"]
    state = (found[0].get("emailMarketingConsent") or {}).get("marketingState")
    if tags:
        r = _gql("""mutation($id:ID!,$t:[String!]!){tagsAdd(id:$id,tags:$t){userErrors{message}}}""",
                 {"id": cid, "t": tags})["tagsAdd"]
        if r["userErrors"]:
            raise RuntimeError(f"tagsAdd {email}: {r['userErrors']}")
    if state == "SUBSCRIBED":
        return "updated"
    if state == "UNSUBSCRIBED":
        return "kept_unsubscribed"
    r = _gql(
        """mutation($i:CustomerEmailMarketingConsentUpdateInput!){customerEmailMarketingConsentUpdate(input:$i){userErrors{field message}}}""",
        {"i": {"customerId": cid, "emailMarketingConsent": {"marketingState": "SUBSCRIBED", "marketingOptInLevel": "SINGLE_OPT_IN"}}},
    )["customerEmailMarketingConsentUpdate"]
    if r["userErrors"]:
        raise RuntimeError(f"consent {email}: {r['userErrors']}")
    return "subscribed"


def upsert_lead_async(**kw):
    """Fire and forget from a request handler; never breaks the form."""
    if not configured():
        print("Harker Shopify: not configured, lead not added to customer list")
        return
    def _run():
        try:
            print(f"Harker Shopify lead {kw.get('email')}: {upsert_lead(**kw)}")
        except Exception as e:
            print(f"Harker Shopify lead error {kw.get('email')}: {e}")
    threading.Thread(target=_run, daemon=True).start()
