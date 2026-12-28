"""
Meta Lead Gen webhook — fires when someone submits the Lumen lead form,
fetches the lead fields from the Graph API, and emails Kendall instantly.

Env vars required:
  META_LEADS_VERIFY_TOKEN   — must match the token set in Meta App Dashboard
  META_LEADS_ACCESS_TOKEN   — Lumen Marketing Co. page access token
  RESEND_API_KEY            — already set on Railway
"""

import os
import json
import threading
import requests
from flask import Blueprint, request, jsonify

meta_leads_bp = Blueprint("meta_leads", __name__)

VERIFY_TOKEN  = os.environ.get("META_LEADS_VERIFY_TOKEN", "lumen-meta-leads-verify")
ACCESS_TOKEN  = os.environ.get("META_LEADS_ACCESS_TOKEN", "")
RESEND_API_KEY = os.environ.get("RESEND_API_KEY", "")
NOTIFY_EMAIL  = "kendall@lumenmarketing.co"
NOTIFY_FROM   = "Lumen Leads <kendall@lumenmarketing.co>"
GRAPH_BASE    = "https://graph.facebook.com/v21.0"

# Only process leads from the Lumen lead gen form — ignore all others
LUMEN_FORM_ID = "1732856481398908"
# Contractor OS forms (v3, v4): GHL's Facebook sync drops the SMS consent checkbox, so we tag consent ourselves
CONTRACTOR_OS_FORMS = {"1744568389931261", "1112695987957803", "1611807910677456"}
SMS_CONSENT_FIELD = "aT1i67kZpyKP6HHe5ONA"   # GHL contact field "SMS Consent" (MK7 sub-account)
# First text, matched to the "weakest part of your business" answer on the form (Kendall approved 07.10)
FIRST_TEXT = {
    "not_enough_leads": "Hey {first}, it's Kendall from Lumen Marketing Solutions. You said getting enough leads is the hardest part right now, and that's exactly what I fix for contractors. Got 10 minutes today for a quick call?",
    "slow_reply": "Hey {first}, it's Kendall from Lumen Marketing Solutions. You said leads go cold before you can get back to them. This text hit your phone within a minute of you hitting submit, and that's what every one of your leads would get. Got 10 minutes today for a quick call?",
    "no_follow_up": "Hey {first}, it's Kendall from Lumen Marketing Solutions. You said there's no time to follow up on quotes. My system does the follow up for you until they book. Got 10 minutes today for a quick call?",
    "slow_season": "Hey {first}, it's Kendall from Lumen Marketing Solutions. You said the slow months hurt the most. I fill your calendar with booked estimates before the slow season hits. Got 10 minutes today for a quick call?",
}
# Leads arrive from Meta with no time zone, so GHL would print booking times in the sub-account's Boise time.
# Set the contact's time zone from the phone area code (western states, where Contractor OS runs ads).
_TZ_BY_AREA = {}
for _tz, _codes in {
    "America/Los_Angeles": "206 253 360 425 509 564 458 503 541 971 702 725 775 209 213 279 310 323 341 350 408 415 424 442 "
                           "510 530 559 562 619 626 628 650 657 661 669 707 714 747 760 805 818 820 831 840 858 909 916 925 949 951",
    "America/Phoenix": "480 520 602 623 928",
    "America/Boise": "208 986",
    "America/Denver": "303 719 720 970 983 385 435 801 406 505 575 307",
    "America/Chicago": "210 214 254 281 325 346 361 409 430 432 469 512 682 713 726 737 806 817 830 832 903 915 936 940 945 956 972 979",
}.items():
    for _c in _codes.split():
        _TZ_BY_AREA[_c] = _tz


def _tz_for_phone(phone):
    d = "".join(ch for ch in phone if ch.isdigit())
    if len(d) == 11 and d.startswith("1"):
        d = d[1:]
    return _TZ_BY_AREA.get(d[:3]) if len(d) == 10 else None


FIRST_TEXT_DEFAULT = "Hey {first}, it's Kendall from Lumen Marketing Solutions. Just saw your form come through. I help contractors get more leads and reply to every one of them in under a minute. Got 10 minutes today for a quick call?"

# Phoenix landscapers campaign (Dec 2026): our own form, no GHL Facebook sync, so we create the contact,
# email Kendall and send the first text ourselves. Texts only go out 8am to 8pm Phoenix time.
PHOENIX_FORMS = {"2425443864870699", "1531765508865481", "1716142946552158"}  # v1, v2, v3 (live)
PHOENIX_TAGS = ["meta lead form", "phoenix landscapers"]
PHOENIX_TZ = "America/Phoenix"
PHOENIX_PIPELINE = "SIdw3iRc9iSN3x8x5SsQ"  # "Lumen Website" pipeline
PHOENIX_STAGE_ID = "895de92a-5494-47f3-905b-e54ad4c0bee4"  # "Lumen Ad - New Lead", added Dec 23 2026 after New Lead
PHOENIX_BOOKED_STAGE_ID = "082971e9-a046-4b45-95f0-9baa158935d3"  # "Call Booked"
# AI speed-to-lead call (Retell). Only forms whose consent covers automated calls (v2, v3).
PHX_CALL_FORMS = {"1531765508865481", "1716142946552158"}
PHX_RETELL_AGENT = os.environ.get("PHX_RETELL_AGENT", "agent_51a401a7608d08fdd08260b6da")  # "Lumen Phoenix Inbound Leads (John)"
PHX_RETELL_FROM = os.environ.get("PHX_RETELL_FROM", "+12082474915")
PHX_CALL_DELAY_S = 60
PHX_CALENDAR = "KAu6wku82FcqXDWSYTTP"   # Lumen Strategy Call
PHX_CAL_USER = "vMYChDylUdK0pm0Djqd1"
_PHX_KEYS = {  # option keys -> labels, in case Meta returns keys instead of labels
    "work_0": "Patios, walls and hardscape", "work_1": "Landscape design and install", "work_2": "Mowing and maintenance",
    "work_3": "I don't own a landscape company",
    "job_size_0": "Under $2,000", "job_size_1": "$2,000 to $10,000", "job_size_2": "$10,000 to $30,000", "job_size_3": "Over $30,000",
    "headache_0": "Estimates that go nowhere", "headache_1": "Junk or shared leads", "headache_2": "Too many small jobs",
    "headache_3": "Not enough work coming in", "headache_4": "Finding workers",
    "capacity_0": "Yes", "capacity_1": "Maybe", "capacity_2": "No, we're full",
}
_PHX_HEADACHE = {
    "Estimates that go nowhere": "estimates that go nowhere",
    "Junk or shared leads": "junk and shared leads",
    "Too many small jobs": "too many small jobs",
    "Not enough work coming in": "getting more work coming in",
    "Finding workers": "finding good guys to hire",
}
PHX_TEXT = ("Hey {first}, it's Kendall from Lumen Marketing. You filled out my form about {headache}. "
            "I used to run a landscape company so I get it. Got 10 minutes today or tomorrow for a quick call? "
            "Reply STOP to opt out.")
PHX_TEXT_DEFAULT = ("Hey {first}, it's Kendall from Lumen Marketing. Just saw your form come through. "
                    "I used to run a landscape company and now I help landscapers get more jobs. "
                    "Got 10 minutes today or tomorrow for a quick call? Reply STOP to opt out.")


# ─── Webhook verification (Meta GET handshake) ───────────────────────────────

@meta_leads_bp.route("/webhooks/meta-leads", methods=["GET"])
def verify():
    mode      = request.args.get("hub.mode")
    token     = request.args.get("hub.verify_token")
    challenge = request.args.get("hub.challenge")
    if mode == "subscribe" and token == VERIFY_TOKEN:
        return challenge, 200
    return "Forbidden", 403


# ─── Lead event receiver ─────────────────────────────────────────────────────

@meta_leads_bp.route("/webhooks/meta-leads", methods=["POST"])
def receive():
    data = request.get_json(silent=True) or {}
    for entry in data.get("entry", []):
        for change in entry.get("changes", []):
            if change.get("field") == "leadgen":
                val = change.get("value", {})
                form_id = str(val.get("form_id") or "")
                leadgen_id = val.get("leadgen_id")
                print(f"[Meta Leads] leadgen {leadgen_id} form {form_id}")
                if leadgen_id and form_id == LUMEN_FORM_ID:
                    threading.Thread(
                        target=_process_lead, args=(leadgen_id,), daemon=True
                    ).start()
                elif leadgen_id and form_id in PHOENIX_FORMS and _claim_lead(leadgen_id):
                    threading.Thread(target=_process_phoenix, args=(leadgen_id,), daemon=True).start()
                elif leadgen_id and form_id in CONTRACTOR_OS_FORMS and _claim_lead(leadgen_id):
                    threading.Thread(
                        target=_tag_sms_consent, args=(leadgen_id,), daemon=True
                    ).start()
    return jsonify({"ok": True})


# ─── Lead processing ─────────────────────────────────────────────────────────

def _process_lead(leadgen_id):
    try:
        r = requests.get(
            f"{GRAPH_BASE}/{leadgen_id}",
            params={
                "access_token": ACCESS_TOKEN,
                "fields": "field_data,created_time,ad_name,adset_name,campaign_name,form_id",
            },
            timeout=8,
        )
        lead = r.json()
        if "error" in lead:
            print(f"[Meta Leads] Graph error for {leadgen_id}: {lead['error']}")
            return

        fields = {
            f["name"]: (f["values"][0] if f.get("values") else "")
            for f in lead.get("field_data", [])
        }

        name     = fields.get("full_name") or fields.get("name") or "(no name)"
        phone    = fields.get("phone_number") or fields.get("phone") or "(no phone)"
        business = fields.get("business_type") or "(not provided)"
        ad_name  = lead.get("ad_name") or lead.get("adset_name") or "Unknown ad"

        _send_email(name=name, phone=phone, business=business, ad_name=ad_name, leadgen_id=leadgen_id)

    except Exception as e:
        print(f"[Meta Leads] exception processing {leadgen_id}: {e}")


def _tag_sms_consent(leadgen_id):
    """If the lead ticked the SMS consent box, tag their GHL contact sms-consent (the text workflow's trigger)."""
    import time
    from ghl_sms_provider import _ghl
    try:
        lead = requests.get(f"{GRAPH_BASE}/{leadgen_id}", params={
            "access_token": ACCESS_TOKEN, "fields": "field_data,custom_disclaimer_responses"}, timeout=8).json()
        if "error" in lead:
            print(f"[Meta Leads] Graph error for {leadgen_id}: {lead['error']}")
            return
        consented = any(c.get("checkbox_key") == "sms_consent" and str(c.get("is_checked")) == "1"
                        for c in lead.get("custom_disclaimer_responses") or [])
        fields = {f["name"]: (f["values"][0] if f.get("values") else "") for f in lead.get("field_data", [])}
        phone = fields.get("phone_number", "")
        print(f"[Meta Leads] Contractor OS lead {leadgen_id} sms_consent={consented}")
        from ghl_sms_provider import notify_owner
        who = f"{fields.get('full_name', '').title()} {phone}".strip()
        detail = ", ".join(v.replace("_", " ") for v in (fields.get("business_type"), fields.get("monthly_revenue"), fields.get("weakest_part")) if v)
        if not consented or not phone:
            notify_owner(f"New Contractor OS lead, NO text consent, call now: {who} ({detail})")
        else:
            notify_owner(f"New Contractor OS lead, texting them now: {who} ({detail})")
        if not phone:
            return
        loc = os.environ.get("GHL_SMS_LOCATION_ID", "6b4I6ILHBVcWQYlmPj3i")
        tz = _tz_for_phone(phone)
        # GHL's Facebook sync creates the contact a few seconds after the lead, so wait for it
        for _ in range(18):
            time.sleep(10)
            r = _ghl("GET", "/contacts/search/duplicate", loc, version="2021-07-28",
                     params={"locationId": loc, "number": phone})
            contact = (r.json() if r.ok else {}).get("contact")
            if not contact:
                continue
            update = {"timezone": tz} if tz else {}
            if consented:
                update["customFields"] = [{"id": SMS_CONSENT_FIELD, "value": "Yes"}]
            if update:  # time zone first, so any booking text prints the lead's own local time
                _ghl("PUT", f"/contacts/{contact['id']}", loc, version="2021-07-28", json=update)
            if not consented:
                return
            _ghl("POST", f"/contacts/{contact['id']}/tags", loc, version="2021-07-28", json={"tags": ["sms-consent", "contractor-os-sms"]})
            print(f"[Meta Leads] tagged sms-consent on GHL contact {contact['id']} (tz {tz})")
            if os.environ.get("SERVER_FIRST_TEXT", "on").lower() == "off":
                return  # GHL workflow (trigger: tag contractor-os-sms) owns the first text now
            first = (fields.get("full_name", "").split() or ["there"])[0].title()
            text = FIRST_TEXT.get(fields.get("weakest_part"), FIRST_TEXT_DEFAULT).format(first=first)
            # Sent through GHL so it shows in the conversation; GHL routes it to our SignalHouse provider
            r = _ghl("POST", "/conversations/messages", loc, json={"type": "SMS", "contactId": contact["id"], "message": text})
            print(f"[Meta Leads] first text to {contact['id']}: HTTP {r.status_code}")
            return
        print(f"[Meta Leads] no GHL contact for {leadgen_id} after 3 min, consent not tagged")
    except Exception as e:
        print(f"[Meta Leads] consent tagging failed for {leadgen_id}: {e}")


# ─── Phoenix landscapers ─────────────────────────────────────────────────────

def _phx_in_hours():
    from datetime import datetime
    from zoneinfo import ZoneInfo
    h = datetime.now(ZoneInfo(PHOENIX_TZ)).hour
    return 8 <= h < 20


def _phx_send_text(contact_id, text):
    from ghl_sms_provider import _ghl
    loc = os.environ.get("GHL_SMS_LOCATION_ID", "6b4I6ILHBVcWQYlmPj3i")
    r = _ghl("POST", "/conversations/messages", loc, json={"type": "SMS", "contactId": contact_id, "message": text})
    print(f"[Meta Leads] Phoenix first text to {contact_id}: HTTP {r.status_code}")
    return r.ok


def _phx_queue(contact_id, text):
    from ghl_sms_provider import _db
    with _db() as con:
        con.execute("CREATE TABLE IF NOT EXISTS phx_pending_texts (contact_id TEXT PRIMARY KEY, text TEXT, created_at REAL)")
        con.execute("INSERT OR IGNORE INTO phx_pending_texts VALUES (?, ?, strftime('%s','now'))", (contact_id, text))


def _phx_send_pending():
    """Called by the poller: send queued night time texts once it's 8am in Phoenix."""
    if not _phx_in_hours():
        return
    from ghl_sms_provider import _db
    with _db() as con:
        con.execute("CREATE TABLE IF NOT EXISTS phx_pending_texts (contact_id TEXT PRIMARY KEY, text TEXT, created_at REAL)")
        rows = con.execute("SELECT contact_id, text FROM phx_pending_texts").fetchall()
    for cid, text in rows:
        if _phx_send_text(cid, text):
            with _db() as con:
                con.execute("DELETE FROM phx_pending_texts WHERE contact_id=?", (cid,))


def _phx_e164(phone):
    d = "".join(c for c in phone or "" if c.isdigit())
    if len(d) == 10:
        return "+1" + d
    if len(d) == 11 and d.startswith("1"):
        return "+" + d
    return None


PHX_VM_TEXTED = ("Hey {first}, this is John with Lumen. You filled out our form about getting more landscape jobs, "
                 "so I wanted to reach out real quick. We just sent you a text, so whenever you get a sec, reply there "
                 "and we'll find a time that works. Happy holidays!")
PHX_VM_NO_TEXT = ("Hey {first}, this is John with Lumen. You filled out our form about getting more landscape jobs, "
                  "so I wanted to reach out real quick. We'll try you again soon. Happy holidays!")


def _phx_text_status(contact_id):
    """Latest outbound SMS status for this contact in GHL: delivered, sent, pending, failed, undelivered, or None."""
    from ghl_sms_provider import _ghl
    loc = os.environ.get("GHL_SMS_LOCATION_ID", "6b4I6ILHBVcWQYlmPj3i")
    try:
        c = _ghl("GET", "/conversations/search", loc, params={"locationId": loc, "contactId": contact_id}).json()
        convs = c.get("conversations") or []
        if not convs:
            return None
        m = _ghl("GET", f"/conversations/{convs[0]['id']}/messages", loc, params={"limit": 20}).json()
        for x in (m.get("messages") or {}).get("messages") or []:
            if x.get("direction") == "outbound" and "SMS" in str(x.get("messageType")):
                return (x.get("status") or "pending").lower()
    except Exception as e:
        print(f"[Meta Leads] Phoenix text check failed for {contact_id}: {e}")
    return None


def _phx_confirm_text(info):
    """Before the AI call: make sure the first text really went out. Resends once if it didn't. True = text is out."""
    import time
    cid = info.get("contact_id")
    for attempt in range(2):
        for _ in range(4):
            s = _phx_text_status(cid)
            if s in ("delivered", "sent"):
                return True
            if s in ("failed", "undelivered", None):
                break
            time.sleep(10)  # still pending, give the carrier a moment
        if attempt == 0 and info.get("text"):
            print(f"[Meta Leads] Phoenix text to {cid} not out (status {s}), resending before the call")
            _phx_send_text(cid, info["text"])
            time.sleep(15)
    print(f"[Meta Leads] Phoenix text to {cid} NOT confirmed, voicemail will not mention a text")
    return False


def _phx_place_call(info):
    """Start the Retell call now. info: contact_id, phone, first_name, company_name, work, job_size, headache, capacity, text."""
    from datetime import datetime
    from zoneinfo import ZoneInfo
    key = os.environ.get("RETELL_API_KEY", "")
    if not key:
        print("[Meta Leads] Phoenix AI call skipped: RETELL_API_KEY not set")
        return False
    if not _phx_in_hours():
        _phx_queue_call(info)
        return False
    texted = _phx_confirm_text(info)
    v = {k: info.get(k) or "unknown" for k in ("first_name", "company_name", "work", "job_size", "headache", "capacity")}
    fn = info.get("first_name") if info.get("first_name") not in (None, "", "there") else ""
    vm = (PHX_VM_TEXTED if texted else PHX_VM_NO_TEXT).format(first=fn).replace("Hey , ", "Hey, ")
    v["voicemail_line"] = vm
    v["text_sent"] = "yes" if texted else "no"
    from datetime import timedelta
    now = datetime.now(ZoneInfo(PHOENIX_TZ))
    v["today"] = now.strftime("%A, %B %-d, %Y")
    v["upcoming_days"] = "; ".join((now + timedelta(days=i)).strftime("%A %B %-d") for i in range(1, 15))
    try:
        r = requests.post("https://api.retellai.com/v2/create-phone-call", timeout=15,
                          headers={"Authorization": f"Bearer {key}"},
                          json={"from_number": PHX_RETELL_FROM, "to_number": info["phone"],
                                "override_agent_id": PHX_RETELL_AGENT, "retell_llm_dynamic_variables": v,
                                "metadata": {"source": "phoenix_lead", "contact_id": info.get("contact_id", ""),
                                             "name": info.get("name", ""), "company": info.get("company_name", "")}})
        print(f"[Meta Leads] Phoenix AI call to {info.get('contact_id')}: HTTP {r.status_code} {r.text[:150]}")
        return r.ok
    except Exception as e:
        print(f"[Meta Leads] Phoenix AI call failed: {e}")
        return False


def _phx_schedule_call(info, delay=PHX_CALL_DELAY_S):
    t = threading.Timer(delay, _phx_place_call, args=(info,))
    t.daemon = True
    t.start()


def _phx_queue_call(info):
    from ghl_sms_provider import _db
    with _db() as con:
        con.execute("CREATE TABLE IF NOT EXISTS phx_pending_calls (contact_id TEXT PRIMARY KEY, info TEXT, created_at REAL)")
        con.execute("INSERT OR IGNORE INTO phx_pending_calls VALUES (?, ?, strftime('%s','now'))",
                    (info.get("contact_id", ""), json.dumps(info)))


def _phx_send_pending_calls():
    """Morning: call the night time leads, a minute after their text went out."""
    if not _phx_in_hours():
        return
    from ghl_sms_provider import _db
    with _db() as con:
        con.execute("CREATE TABLE IF NOT EXISTS phx_pending_calls (contact_id TEXT PRIMARY KEY, info TEXT, created_at REAL)")
        rows = con.execute("SELECT contact_id, info FROM phx_pending_calls").fetchall()
        con.execute("DELETE FROM phx_pending_calls")
    for i, (cid, info) in enumerate(rows):
        _phx_schedule_call(json.loads(info), delay=PHX_CALL_DELAY_S + i * 20)


def _process_phoenix(leadgen_id):
    from ghl_sms_provider import _ghl, notify_owner
    loc = os.environ.get("GHL_SMS_LOCATION_ID", "6b4I6ILHBVcWQYlmPj3i")
    try:
        lead = requests.get(f"{GRAPH_BASE}/{leadgen_id}", params={
            "access_token": ACCESS_TOKEN, "fields": "field_data,created_time,ad_name,adset_name,campaign_name,form_id"}, timeout=10).json()
        if "error" in lead:
            print(f"[Meta Leads] Graph error for Phoenix lead {leadgen_id}: {lead['error']}")
            return
        f = {x["name"]: (x["values"][0] if x.get("values") else "") for x in lead.get("field_data", [])}
        f = {k: _PHX_KEYS.get(v, v) for k, v in f.items()}
        name = (f.get("full_name") or "").strip().title() or "(no name)"
        phone = f.get("phone_number", "")
        company = f.get("company_name", "")
        work, size, headache, capacity = f.get("work", ""), f.get("job_size", ""), f.get("headache", ""), f.get("capacity", "")
        not_owner = work.startswith("I don't own")
        good = (not not_owner) and work != "Mowing and maintenance" and size != "Under $2,000" and capacity in ("Yes", "Maybe")
        ad_name = lead.get("ad_name") or "Unknown ad"
        answers = [("Company", company), ("Work", work), ("Job size", size), ("Headache", headache),
                   ("Room for work", capacity), ("Good lead?", "YES" if good else "maybe not")]
        print(f"[Meta Leads] Phoenix lead {leadgen_id}: {name} good={good} not_owner={not_owner}")

        # GHL contact
        first, _, last = name.partition(" ")
        tags = PHOENIX_TAGS + (["good lead"] if good else []) + (["not an owner"] if not_owner else [])
        body = {"locationId": loc, "firstName": first, "lastName": last, "phone": phone, "companyName": company,
                "source": "Meta lead form: Phoenix landscapers", "timezone": PHOENIX_TZ, "tags": tags}
        r = _ghl("POST", "/contacts/upsert", loc, version="2021-07-28", json=body)
        cid = (r.json().get("contact") or {}).get("id") if r.ok else None
        if not cid:
            print(f"[Meta Leads] Phoenix GHL upsert failed {r.status_code}: {r.text[:300]}")
        else:
            note = "Meta lead form (Phoenix landscapers)\n" + "\n".join(f"{k}: {v}" for k, v in answers) + f"\nAd: {ad_name}"
            _ghl("POST", f"/contacts/{cid}/notes", loc, version="2021-07-28", json={"body": note})
            try:
                # Private integration token (same one lumen_site.py uses); the OAuth app token can't create opportunities
                body = {"locationId": loc, "pipelineId": PHOENIX_PIPELINE, "pipelineStageId": PHOENIX_STAGE_ID,
                        "contactId": cid, "name": f"{name} ({company or 'Phoenix landscaper'})", "status": "open",
                        "source": "Meta lead form"}
                pit = os.environ.get("GHL_MK7_PIT", "")
                if pit:
                    o = requests.post("https://services.leadconnectorhq.com/opportunities/", json=body, timeout=15,
                                      headers={"Authorization": f"Bearer {pit}", "Version": "2021-07-28", "Accept": "application/json"})
                else:
                    o = _ghl("POST", "/opportunities/", loc, version="2021-07-28", json=body)
                print(f"[Meta Leads] Phoenix opportunity: HTTP {o.status_code} {o.text[:200]}")
            except Exception as e:
                print(f"[Meta Leads] Phoenix opportunity failed: {e}")

        # First text to every lead (most "not an owner" picks are owners who tapped the wrong answer)
        texted = "no (GHL contact failed)"
        if cid and phone:
            fn = first or "there"
            h = _PHX_HEADACHE.get(headache)
            text = PHX_TEXT.format(first=fn, headache=h) if h else PHX_TEXT_DEFAULT.format(first=fn)
            if _phx_in_hours():
                texted = "yes, just now" if _phx_send_text(cid, text) else "FAILED, text them yourself"
            else:
                _phx_queue(cid, text)
                texted = "queued for 8am Phoenix time"
        answers.append(("First text", texted))

        # AI call about a minute after the text (only forms whose consent covers automated calls)
        called = "no"
        text = text if (cid and phone) else ""
        e164 = _phx_e164(phone)
        if cid and e164 and str(lead.get("form_id")) in PHX_CALL_FORMS:
            if not os.environ.get("RETELL_API_KEY"):
                called = "no (RETELL_API_KEY not set on the server)"
            else:
                info = {"contact_id": cid, "phone": e164, "name": name, "first_name": first or "there",
                        "company_name": company, "work": work, "job_size": size, "headache": headache, "capacity": capacity, "text": text}
                if _phx_in_hours():
                    _phx_schedule_call(info)
                    called = "yes, AI call in about 1 minute"
                else:
                    _phx_queue_call(info)
                    called = "queued for 8am Phoenix time, right after the text"
        answers.append(("AI call", called))

        _send_email(name=name, phone=phone or "(no phone)", business=company or work or "(not provided)",
                    ad_name=ad_name, leadgen_id=leadgen_id, extra=answers,
                    subject=f"{'GOOD ' if good else ''}Phoenix lead: {name}{' (' + company + ')' if company else ''}")
        notify_owner(f"New Phoenix landscaper lead{' (GOOD)' if good else ''}: {name} {phone} {company}. {work}, {size}, {headache}. Text: {texted}")
    except Exception as e:
        print(f"[Meta Leads] Phoenix lead {leadgen_id} failed: {e}")


# ─── Contractor OS poller ────────────────────────────────────────────────────
# Meta's leadgen webhook for this page is delivered to another app's endpoint, so it never reaches us.
# Poll both forms instead; each lead is handled once (dedupe table in ghl_sms.db, shared with the webhook path).

def _claim_lead(leadgen_id):
    """True the first time a lead id is seen; False if it was already handled."""
    from ghl_sms_provider import _db
    with _db() as con:
        con.execute("CREATE TABLE IF NOT EXISTS processed_leads (leadgen_id TEXT PRIMARY KEY, created_at REAL)")
        cur = con.execute("INSERT OR IGNORE INTO processed_leads VALUES (?, strftime('%s','now'))", (leadgen_id,))
        return cur.rowcount == 1


def _poll_once(seed=False):
    for form_id in PHOENIX_FORMS:
        r = requests.get(f"{GRAPH_BASE}/{form_id}/leads",
                         params={"access_token": ACCESS_TOKEN, "fields": "id", "limit": 25}, timeout=10).json()
        if "error" in r:
            print(f"[Meta Leads] poll error on Phoenix form {form_id}: {r['error'].get('message')}")
            continue
        for lead in r.get("data", []):
            if _claim_lead(lead["id"]) and not seed:
                print(f"[Meta Leads] poller picked up Phoenix lead {lead['id']}")
                threading.Thread(target=_process_phoenix, args=(lead["id"],), daemon=True).start()
    _phx_send_pending()
    _phx_send_pending_calls()
    for form_id in CONTRACTOR_OS_FORMS:
        r = requests.get(f"{GRAPH_BASE}/{form_id}/leads",
                         params={"access_token": ACCESS_TOKEN, "fields": "id", "limit": 25}, timeout=10).json()
        if "error" in r:
            print(f"[Meta Leads] poll error on form {form_id}: {r['error'].get('message')}")
            continue
        for lead in r.get("data", []):
            if _claim_lead(lead["id"]) and not seed:
                print(f"[Meta Leads] poller picked up {lead['id']} on form {form_id}")
                threading.Thread(target=_tag_sms_consent, args=(lead["id"],), daemon=True).start()


def start_contractor_poller():
    import time
    from ghl_sms_provider import _db
    with _db() as con:
        con.execute("CREATE TABLE IF NOT EXISTS processed_leads (leadgen_id TEXT PRIMARY KEY, created_at REAL)")
        first_run = con.execute("SELECT COUNT(*) FROM processed_leads").fetchone()[0] == 0

    def loop():
        seed = first_run  # first ever run: mark existing leads as handled so nobody gets a late text
        while True:
            try:
                _poll_once(seed=seed)
                seed = False
            except Exception as e:
                print(f"[Meta Leads] poller exception: {e}")
            time.sleep(30)

    threading.Thread(target=loop, daemon=True).start()
    print(f"[Meta Leads] Contractor OS poller started (seed existing leads: {first_run})")


# ─── Email notification ───────────────────────────────────────────────────────

def _send_email(*, name, phone, business, ad_name, leadgen_id, extra=None, subject=None):
    if not RESEND_API_KEY:
        print("[Meta Leads] RESEND_API_KEY not set — skipping email")
        return

    digits = "".join(c for c in phone if c.isdigit())
    if len(digits) == 10:
        phone_tel = f"+1{digits}"
    elif len(digits) == 11 and digits.startswith("1"):
        phone_tel = f"+{digits}"
    else:
        phone_tel = digits or phone

    import html as _h
    extra_html = ""
    if extra:
        rows = "".join(f'<tr><td style="padding:6px 0;color:#5C5C5C;width:120px;">{_h.escape(k)}</td>'
                       f'<td style="font-weight:600;">{_h.escape(str(v or "-"))}</td></tr>' for k, v in extra)
        extra_html = ('<tr><td style="padding:24px 32px 0;"><div style="font-size:11px;letter-spacing:0.22em;'
                      'text-transform:uppercase;color:#1a1a1a;font-weight:700;margin-bottom:10px;opacity:0.5;">Answers</div>'
                      f'<table cellpadding="0" cellspacing="0" border="0" width="100%" style="font-size:14px;">{rows}</table></td></tr>')
    name, business = _h.escape(name), _h.escape(business)
    html = f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"></head>
<body style="margin:0;padding:0;background:#f4f1ec;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif;color:#1A1A1A;">
<table cellpadding="0" cellspacing="0" border="0" width="100%" style="background:#f4f1ec;padding:32px 16px;">
<tr><td align="center">
<table cellpadding="0" cellspacing="0" border="0" width="600" style="max-width:600px;width:100%;background:#ffffff;border-radius:16px;overflow:hidden;box-shadow:0 2px 12px rgba(0,0,0,0.06);">

<tr><td style="background:#1a1a1a;padding:22px 32px;color:#fff;">
  <div style="font-size:11px;letter-spacing:0.22em;text-transform:uppercase;font-weight:600;opacity:0.7;">Lumen Marketing · Meta Lead Form</div>
  <div style="font-size:22px;font-weight:700;margin-top:6px;">New lead just came in</div>
</td></tr>

<tr><td style="padding:28px 32px 8px;">
  <div style="font-size:26px;font-weight:700;">{name}</div>
  <div style="color:#5C5C5C;font-size:14px;margin-top:6px;">{business}</div>
</td></tr>

<tr><td style="padding:24px 32px 0;">
  <div style="font-size:11px;letter-spacing:0.22em;text-transform:uppercase;color:#1a1a1a;font-weight:700;margin-bottom:10px;opacity:0.5;">Contact</div>
  <table cellpadding="0" cellspacing="0" border="0" width="100%" style="font-size:14px;">
    <tr><td style="padding:6px 0;color:#5C5C5C;width:80px;">Phone</td>
        <td><a href="tel:{phone_tel}" style="color:#1A1A1A;text-decoration:none;font-weight:600;">{phone}</a></td></tr>
  </table>
</td></tr>

{extra_html}
<tr><td style="padding:20px 32px 0;">
  <a href="tel:{phone_tel}" style="display:inline-block;background:#1a1a1a;color:#fff;text-decoration:none;padding:14px 24px;border-radius:10px;font-weight:600;font-size:14px;margin-right:8px;margin-bottom:8px;">Call them</a>
  <a href="sms:{phone_tel}" style="display:inline-block;background:#fff;color:#1a1a1a;text-decoration:none;padding:12.5px 22.5px;border-radius:10px;font-weight:600;font-size:14px;border:1.5px solid #1a1a1a;margin-bottom:8px;">Text them</a>
</td></tr>

<tr><td style="padding:24px 32px 28px;">
  <div style="font-size:11px;letter-spacing:0.22em;text-transform:uppercase;color:#1a1a1a;font-weight:700;margin-bottom:10px;opacity:0.5;">Attribution</div>
  <table cellpadding="0" cellspacing="0" border="0" width="100%" style="font-size:12px;color:#5C5C5C;">
    <tr><td style="padding:4px 0;">Ad</td><td style="text-align:right;color:#1A1A1A;">{ad_name}</td></tr>
    <tr><td style="padding:4px 0;">Lead ID</td><td style="text-align:right;font-family:'SF Mono',Menlo,monospace;color:#1A1A1A;">{leadgen_id}</td></tr>
  </table>
</td></tr>

<tr><td style="background:#FAF7F2;padding:16px 32px;text-align:center;">
  <div style="font-size:11px;color:#5C5C5C;letter-spacing:0.06em;">Lumen Mainframe · Meta Lead Gen</div>
</td></tr>

</table></td></tr></table>
</body></html>"""

    subject = subject or f"New Lead — {name} — {business}"
    payload = {
        "from": NOTIFY_FROM,
        "to": [NOTIFY_EMAIL],
        "subject": subject,
        "html": html,
    }
    try:
        r = requests.post(
            "https://api.resend.com/emails",
            headers={
                "Authorization": f"Bearer {RESEND_API_KEY}",
                "Content-Type": "application/json",
            },
            json=payload,
            timeout=8,
        )
        if r.status_code >= 300:
            print(f"[Meta Leads email] {r.status_code}: {r.text[:200]}")
        else:
            print(f"[Meta Leads email] sent for leadgen_id={leadgen_id}")
    except Exception as e:
        print(f"[Meta Leads email] exception: {e}")


# ─── Phoenix AI call results (Retell webhook) ─────────────────────────────────
# Retell posts call events here. We never trust the payload: the call is re-read from Retell's API
# with our own key, and only calls from the Phoenix agent are handled, once each.

def _phx_ghl_pit(method, path, body=None):
    pit = os.environ.get("GHL_MK7_PIT", "")
    return requests.request(method, "https://services.leadconnectorhq.com" + path, json=body, timeout=20,
                            headers={"Authorization": f"Bearer {pit}", "Version": "2021-07-28", "Accept": "application/json"})


def _phx_handle_call(call_id):
    import html as _h
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    from ghl_sms_provider import _db
    key = os.environ.get("RETELL_API_KEY", "")
    c = requests.get(f"https://api.retellai.com/v2/get-call/{call_id}", timeout=20,
                     headers={"Authorization": f"Bearer {key}"}).json()
    if c.get("agent_id") != PHX_RETELL_AGENT:
        return
    with _db() as con:
        con.execute("CREATE TABLE IF NOT EXISTS phx_calls_done (call_id TEXT PRIMARY KEY, created_at REAL)")
        if con.execute("INSERT OR IGNORE INTO phx_calls_done VALUES (?, strftime('%s','now'))", (call_id,)).rowcount != 1:
            return
    meta = c.get("metadata") or {}
    an = c.get("call_analysis") or {}
    d = an.get("custom_analysis_data") or {}
    cid = meta.get("contact_id", "")
    name = meta.get("name") or "Phoenix lead"
    secs = int((c.get("duration_ms") or 0) / 1000)
    outcome = d.get("outcome") or c.get("disconnection_reason") or "unknown"
    when = (d.get("appointment_local_datetime") or "").strip()
    email = (d.get("email") or "").strip().lower() if d.get("email_confident") else ""

    booking = "no booking"
    if when and cid:
        try:
            start = datetime.fromisoformat(when[:16]).replace(tzinfo=ZoneInfo(PHOENIX_TZ))
            if email:
                _phx_ghl_pit("PUT", f"/contacts/{cid}", {"email": email})
            a = _phx_ghl_pit("POST", "/calendars/events/appointments", {
                "calendarId": PHX_CALENDAR, "locationId": "6b4I6ILHBVcWQYlmPj3i", "contactId": cid,
                "assignedUserId": PHX_CAL_USER, "startTime": start.isoformat(),
                "endTime": (start + timedelta(minutes=30)).isoformat(),
                "title": f"Game plan call: {name}{' / ' + meta['company'] if meta.get('company') else ''}",
                "appointmentStatus": "confirmed", "ignoreFreeSlotValidation": True, "toNotify": True})
            boise = start.astimezone(ZoneInfo("America/Boise"))
            booking = (f"Booked {start:%a %b %-d, %-I:%M %p} Phoenix = {boise:%-I:%M %p} Boise"
                       if a.ok else f"BOOKING FAILED ({a.status_code}), book manually: {when} Phoenix time")
            if a.ok:
                o = _phx_ghl_pit("GET", f"/opportunities/search?location_id=6b4I6ILHBVcWQYlmPj3i&contact_id={cid}").json()
                for opp in o.get("opportunities", []):
                    if opp.get("pipelineId") == PHOENIX_PIPELINE:
                        _phx_ghl_pit("PUT", f"/opportunities/{opp['id']}", {"pipelineStageId": PHOENIX_BOOKED_STAGE_ID})
        except Exception as e:
            booking = f"BOOKING FAILED ({e}), book manually: {when} Phoenix time"

    summary = an.get("call_summary") or ""
    if cid:
        _phx_ghl_pit("POST", f"/contacts/{cid}/notes", {"body": f"AI call ({secs}s): {outcome}\n{booking}\n\n{summary}"})
    talked = secs >= 15 or when or d.get("email")
    print(f"[Meta Leads] Phoenix AI call {call_id}: {outcome}, {secs}s, {booking}")
    if not talked or not RESEND_API_KEY:
        return
    subj = f"{'AI BOOKED' if 'Booked' in booking else 'AI call: ' + outcome}: {name} ({secs}s)"
    rows = [("Outcome", outcome), ("Booking", booking), ("Email", d.get("email") or "-"),
            ("Call back", d.get("callback_time") or "-"), ("Summary", summary), ("Length", f"{secs}s")]
    rec = c.get("recording_url")
    body = ('<div style="font-family:-apple-system,Arial;font-size:15px;line-height:1.5;max-width:620px">'
            f'<h2 style="margin:0 0 16px">{_h.escape(subj)}</h2><table cellpadding="8" style="border-collapse:collapse">'
            + "".join(f'<tr><td style="color:#888;vertical-align:top">{k}</td><td>{_h.escape(str(v))}</td></tr>' for k, v in rows)
            + (f'<tr><td style="color:#888">Recording</td><td><a href="{_h.escape(rec)}">listen</a></td></tr>' if rec else "")
            + '</table><h3>Transcript</h3>'
            f'<pre style="white-space:pre-wrap;font-family:inherit;color:#333">{_h.escape(c.get("transcript") or "")}</pre></div>')
    requests.post("https://api.resend.com/emails", timeout=15, headers={"Authorization": f"Bearer {RESEND_API_KEY}"},
                  json={"from": NOTIFY_FROM, "to": [NOTIFY_EMAIL], "subject": subj, "html": body})


@meta_leads_bp.route("/webhooks/retell-phoenix", methods=["POST"])
def retell_phoenix():
    data = request.get_json(silent=True) or {}
    call_id = (data.get("call") or {}).get("call_id")
    if data.get("event") == "call_analyzed" and call_id and os.environ.get("RETELL_API_KEY"):
        threading.Thread(target=lambda: _safe(_phx_handle_call, call_id), daemon=True).start()
    return jsonify({"ok": True})


def _retell_sig_ok(raw, header):
    """X-Retell-Signature: v=<ms>,d=<hex hmac_sha256(body + v, api key)>."""
    import hmac, hashlib, time
    key = os.environ.get("RETELL_API_KEY", "")
    try:
        parts = dict(p.split("=", 1) for p in (header or "").split(","))
        ts, dig = parts["v"], parts["d"]
        if abs(time.time() * 1000 - int(ts)) > 5 * 60 * 1000:
            return False
        want = hmac.new(key.encode(), raw + ts.encode(), hashlib.sha256).hexdigest()
        return bool(key) and hmac.compare_digest(want, dig)
    except Exception:
        return False


def _phx_lookup_caller(phone):
    """A Phoenix ad lead calling our AI number back: their GHL contact and form answers, or None."""
    d = "".join(c for c in phone or "" if c.isdigit())[-10:]
    pit = os.environ.get("GHL_MK7_PIT", "")
    if len(d) != 10 or not pit:
        return None
    loc = os.environ.get("GHL_SMS_LOCATION_ID", "6b4I6ILHBVcWQYlmPj3i")
    h = {"Authorization": f"Bearer {pit}", "Version": "2021-07-28", "Accept": "application/json"}
    r = requests.get("https://services.leadconnectorhq.com/contacts/", headers=h, timeout=4,
                     params={"locationId": loc, "query": d}).json()
    c = next((c for c in r.get("contacts") or []
              if "".join(x for x in c.get("phone") or "" if x.isdigit())[-10:] == d
              and "phoenix landscapers" in [t.lower() for t in c.get("tags") or []]), None)
    if not c:
        return None
    info = {"contact_id": c["id"], "first_name": (c.get("firstName") or "").strip().title() or "there",
            "name": f"{c.get('firstName') or ''} {c.get('lastName') or ''}".strip(), "company_name": c.get("companyName") or "unknown"}
    try:
        notes = requests.get(f"https://services.leadconnectorhq.com/contacts/{c['id']}/notes", headers=h, timeout=4).json()
        for n in notes.get("notes") or []:
            body = n.get("body") or ""
            if body.startswith("Meta lead form (Phoenix"):
                for line in body.splitlines():
                    k, _, v = line.partition(": ")
                    key = {"Work": "work", "Job size": "job_size", "Headache": "headache", "Room for work": "capacity"}.get(k)
                    if key:
                        info[key] = v
                break
    except Exception:
        pass
    return info


@meta_leads_bp.route("/webhooks/retell-inbound", methods=["POST"])
def retell_inbound():
    """Someone calls our AI number. If it's a Phoenix lead calling back, John answers knowing who they are.
    Anyone else gets the number's normal inbound agent."""
    raw = request.get_data()
    xff = [p.strip() for p in (request.headers.get("X-Forwarded-For") or "").split(",") if p.strip()]
    ips = set(xff[-2:] + [request.headers.get("X-Real-IP") or "", request.remote_addr or ""])
    sig_ok = _retell_sig_ok(raw, request.headers.get("X-Retell-Signature"))
    from_retell = "100.20.5.228" in ips  # Retell's published webhook IP
    if not (sig_ok or from_retell):
        sh = (request.headers.get("X-Retell-Signature") or "")[:16]
        print(f"[Meta Leads] retell-inbound: not verified (sig {sh!r}, ips {sorted(ips)}), default agent")
        return jsonify({"call_inbound": {}})
    print(f"[Meta Leads] retell-inbound: verified by {'signature' if sig_ok else 'Retell IP'}")
    data = json.loads(raw or b"{}")
    frm = (data.get("call_inbound") or {}).get("from_number", "")
    try:
        info = _phx_lookup_caller(frm)
    except Exception as e:
        print(f"[Meta Leads] retell-inbound lookup failed: {e}")
        info = None
    if not info:
        return jsonify({"call_inbound": {}})
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    now = datetime.now(ZoneInfo(PHOENIX_TZ))
    fn = info["first_name"] if info["first_name"] != "there" else ""
    v = {k: info.get(k) or "unknown" for k in ("first_name", "company_name", "work", "job_size", "headache", "capacity")}
    v.update({"today": now.strftime("%A, %B %-d, %Y"),
              "upcoming_days": "; ".join((now + timedelta(days=i)).strftime("%A %B %-d") for i in range(1, 15)),
              "inbound": "yes", "callback": "yes", "form_age": "recently", "text_sent": "yes",
              "form_line": "We reached out about the form you filled out on Facebook about getting more landscape jobs."})
    print(f"[Meta Leads] retell-inbound: Phoenix lead {info['contact_id']} calling back, John answers")
    return jsonify({"call_inbound": {
        "override_agent_id": PHX_RETELL_AGENT,
        "dynamic_variables": v,
        "metadata": {"source": "phoenix_lead", "direction": "inbound", "contact_id": info["contact_id"],
                     "name": info.get("name", ""), "company": info.get("company_name", "")},
        "agent_override": {"retell_llm": {"start_speaker": "agent",
                                          "begin_message": f"Hey{' ' + fn if fn else ''}, this is John with Lumen! Thanks for calling us back."}}}})


def _safe(fn, *a):
    try:
        fn(*a)
    except Exception as e:
        print(f"[Meta Leads] {fn.__name__} failed: {e}")
