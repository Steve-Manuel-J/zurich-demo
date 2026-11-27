# Databricks notebook source
# DBTITLE 1,Silver Party Matching
# MAGIC %md
# MAGIC # Silver: Party Matching (match and merge)
# MAGIC
# MAGIC Gives every source record a `party_id`, so one real company or person is counted once across Guidewire PolicyCenter, BillingCenter and Z Horizon. Rules R1 to R10 from the build guide (section 3.3) run in order; any link that conflicts with the names goes to the BA review queue instead of being made.
# MAGIC
# MAGIC **Writes:** `silver.ba_review_queue` (suggested links + BA decision) and `silver.party_xref` (one row per source key).
# MAGIC
# MAGIC | Rule | Links | Outcome |
# MAGIC | --- | --- | --- |
# MAGIC | R1 | Same company number (cleaned) | Link; names differ -> BA |
# MAGIC | R2 | Z Horizon `GW_ACCOUNT_NO` to the Guidewire account | Link if names agree; else BA |
# MAGIC | R3 | Same FIRST or SAP ID | Link (Z Horizon duplicates) |
# MAGIC | R4 | Same cleaned name and postcode | Link |
# MAGIC | R5 | Same cleaned name, different postcode | BA |
# MAGIC | R6 | One typo, a missing word or an abbreviation, same postcode | BA |
# MAGIC | R7 | Payer name matches the insured it pays for, else an organisation of that name | Link billing account |
# MAGIC | R8 | Producer code held in Z Horizon | Link producer to broker |
# MAGIC | R9 | Producer name without its office ("- Leeds", "(Leeds)") | Link other producer codes and agency payers to broker |
# MAGIC | R10 | Same person name + same employer, phone or e-mail user | Link duplicate contacts |
# MAGIC
# MAGIC **Cleaned name:** upper case; punctuation removed; Limited, Ltd, PLC, LLP dropped; Eng/Engg -> Engineering, Svcs -> Services; anything after "t/a" dropped.

# COMMAND ----------

# DBTITLE 1,Load shared settings
# MAGIC %run ../00_Run_All/00_Setup_Config

# COMMAND ----------

# DBTITLE 1,Cleaning and similarity helpers
import re, hashlib
import numpy as np
import pandas as pd

def _nz(s):
    return None if s is None or (isinstance(s, float) and np.isnan(s)) else s

def clean_name(s):
    """Upper case, drop anything after t/a, remove punctuation and legal suffixes, expand abbreviations."""
    s = _nz(s)
    if s is None: return None
    s = re.split(r"\s+T/A\s+", s.upper())[0]
    s = re.sub(r"[^A-Z0-9 ]", " ", s)
    expand = {"ENG": "ENGINEERING", "ENGG": "ENGINEERING", "SVCS": "SERVICES"}
    words = [expand.get(w, w) for w in s.split() if w not in ("LIMITED", "LTD", "PLC", "LLP")]
    return " ".join(words) or None

def clean_reg(s):
    """Companies House number: no spaces, upper case, valid only if 8 digits or SC/NI + 6 digits."""
    s = _nz(s)
    if s is None: return None
    s = s.replace(" ", "").upper()
    return s if re.fullmatch(r"[0-9]{8}|SC[0-9]{6}|NI[0-9]{6}", s) else None

def clean_pc(s):
    """UK postcode: upper case, one space before the last three characters."""
    s = _nz(s)
    if s is None: return None
    s = s.replace(" ", "").upper()
    return s[:-3] + " " + s[-3:]

def strip_office(s):
    """Remove a trailing office: 'X - Leeds' or 'X (Leeds)'."""
    s = _nz(s)
    if s is None: return None
    s = re.sub(r"\s*\([^)]*\)\s*$", "", s)
    return re.sub(r"\s+-\s+[^-]+$", "", s)

def edit_distance(a, b):
    """Edit distance counting a swap of two neighbouring letters as one typo."""
    d = [[0] * (len(b) + 1) for _ in range(len(a) + 1)]
    for i in range(len(a) + 1): d[i][0] = i
    for j in range(len(b) + 1): d[0][j] = j
    for i in range(1, len(a) + 1):
        for j in range(1, len(b) + 1):
            d[i][j] = min(d[i-1][j] + 1, d[i][j-1] + 1, d[i-1][j-1] + (a[i-1] != b[j-1]))
            if i > 1 and j > 1 and a[i-1] == b[j-2] and a[i-2] == b[j-1]:
                d[i][j] = min(d[i][j], d[i-2][j-2] + 1)
    return d[-1][-1]

def _is_abbrev(a, b):
    """a is an abbreviation of b (e.g. HLDGS -> HOLDINGS, INS -> INSURANCE)."""
    if len(a) < 3 or a[0] != b[0] or len(a) >= len(b): return False
    it = iter(b)
    return all(c in it for c in a)

def _token_match(a, b):
    return a == b or (min(len(a), len(b)) >= 5 and edit_distance(a, b) <= 2) or _is_abbrev(a, b) or _is_abbrev(b, a)

def names_agree(a, b):
    """Every word of the shorter name matches a word of the longer one (typos and abbreviations allowed)."""
    if not a or not b: return False
    if a == b: return True
    ta, tb = a.split(), b.split()
    short, long_ = (ta, tb) if len(ta) <= len(tb) else (tb, ta)
    return all(any(_token_match(x, y) for y in long_) for x in short)

def one_typo_or_missing_word(a, b):
    ta, tb = set(a.split()), set(b.split())
    missing_word = (ta < tb or tb < ta) and abs(len(ta) - len(tb)) == 1
    return edit_distance(a, b) <= 1 or missing_word or names_agree(a, b)

print(clean_name("Kestmoor Precision Eng. Ltd t/a Kestmoor"), "|", clean_reg("sc 123456"), "|", clean_pc("cv242ex"), "|", strip_office("Gravgate & Marvmoor Ins Brokers Ltd (Leeds)"))

# COMMAND ----------

# DBTITLE 1,Load bronze and build source records
zh  = spark.table(f"{BRONZE}.zh_customer").toPandas()
pol = spark.table(f"{BRONZE}.gw_policy").toPandas()
bil = spark.table(f"{BRONZE}.gw_billing").toPandas()

org = zh[zh.RECORD_TYPE == "ORGANISATION"].copy()
per = zh[zh.RECORD_TYPE == "PERSON"].copy()

# One record per Guidewire account, producer code and billing account (latest values win)
acc  = pol.sort_values("UpdateTime").groupby("AccountNumber").agg(name=("AccountName", "last"), reg=("AccountCompanyRegNo", "last"), pc=("AccountPostcode", "last")).reset_index()
prod = pol[pol.ProducerCode != DIRECT_PRODUCER_CODE].sort_values("UpdateTime").groupby("ProducerCode").agg(name=("ProducerName", "last")).reset_index()
bca  = bil.sort_values("InvoiceDate").groupby("BillingAccountNumber").agg(name=("BillingAccountName", "last")).reset_index()
agency_accounts = set(bil.loc[bil.BillingMethod == "AgencyBill", "BillingAccountNumber"])

def _records(sys, keys, names, regs, pcs, kind):
    return pd.DataFrame({"node": [f"{sys}|{k}" for k in keys], "sys": sys, "key": list(keys),
                         "cn": list(names), "reg": list(regs), "pc": list(pcs), "kind": kind})

none = lambda n: [None] * n
records = pd.concat([
    _records("ZH", org.ZH_CUST_ID, org.LEGAL_NAME.map(clean_name), org.COMPANY_REG_NO.map(clean_reg), org.POSTCODE.map(clean_pc), "ORGANISATION"),
    _records("GW_ACCOUNT", acc.AccountNumber, acc.name.map(clean_name), acc.reg.map(clean_reg), acc.pc.map(clean_pc), "ORGANISATION"),
    _records("GW_PRODUCER", prod.ProducerCode, prod.name.map(strip_office).map(clean_name), none(len(prod)), none(len(prod)), "ORGANISATION"),
    _records("BC_BILLING_ACCOUNT", bca.BillingAccountNumber, bca.name.map(strip_office).map(clean_name), none(len(bca)), none(len(bca)), "ORGANISATION"),
    _records("ZH", per.ZH_CUST_ID, none(len(per)), none(len(per)), none(len(per)), "PERSON"),
], ignore_index=True)

display(spark.createDataFrame(records.groupby(["sys", "kind"]).size().reset_index(name="source_records")))

# COMMAND ----------

# DBTITLE 1,Match engine: R1 to R4
# Union-find: every source record starts as its own party; each link merges two parties.
parent   = {n: n for n in records.node}
rule_of  = {}   # first rule that linked each record
links    = []   # (rule, record_a, record_b)
ba_queue = []   # (rule, record_a, record_b, reason)
cn = dict(zip(records.node, records.cn))

def find(x):
    while parent[x] != x:
        parent[x] = parent[parent[x]]
        x = parent[x]
    return x

def link(a, b, rule):
    links.append((rule, a, b))
    for n in (a, b): rule_of.setdefault(n, rule)
    ra, rb = find(a), find(b)
    if ra != rb: parent[rb] = ra

companies = records[records.sys.isin(["ZH", "GW_ACCOUNT"]) & (records.kind == "ORGANISATION")]

# R1 Same company number (cleaned); a name conflict goes to the BA
for reg, g in companies[companies.reg.notna()].groupby("reg"):
    nodes = g.node.tolist()
    for x in nodes[1:]:
        if names_agree(cn[nodes[0]], cn[x]): link(nodes[0], x, "R1")
        else: ba_queue.append(("R1", nodes[0], x, "Same company number, names differ (parent number on a subsidiary?)"))

# R2 Z Horizon GW_ACCOUNT_NO, if the names agree
for r in org[org.GW_ACCOUNT_NO.isin(set(acc.AccountNumber))].itertuples():
    a, b = f"ZH|{r.ZH_CUST_ID}", f"GW_ACCOUNT|{r.GW_ACCOUNT_NO}"
    if names_agree(cn[a], cn[b]): link(a, b, "R2")
    else: ba_queue.append(("R2", a, b, "GW_ACCOUNT_NO points at an account with a different name"))

# R3 Same FIRST or SAP ID (Z Horizon duplicates)
for col in ["FIRST_CLIENT_ID", "SAP_BP_ID"]:
    for _, g in zh[zh[col].notna()].groupby(col):
        nodes = [f"ZH|{k}" for k in g.ZH_CUST_ID]
        for x in nodes[1:]: link(nodes[0], x, "R3")

# R4 Same cleaned name and postcode
for _, g in companies[companies.cn.notna() & companies.pc.notna()].groupby(["cn", "pc"]):
    nodes = g.node.tolist()
    for x in nodes[1:]: link(nodes[0], x, "R4")

print({r: sum(1 for l in links if l[0] == r) for r in ["R1", "R2", "R3", "R4"]}, "| to BA:", pd.Series([q[0] for q in ba_queue]).value_counts().to_dict())

# COMMAND ----------

# DBTITLE 1,Match engine: R7 to R10
# R8 Producer code held in Z Horizon -> broker
for r in org[org.GW_PRODUCER_CODE.isin(set(prod.ProducerCode))].itertuples():
    link(f"ZH|{r.ZH_CUST_ID}", f"GW_PRODUCER|{r.GW_PRODUCER_CODE}", "R8")

# R9 Producer name without its office -> broker (best word overlap wins); agency payers -> broker
brokers = [(f"ZH|{r.ZH_CUST_ID}", clean_name(r.LEGAL_NAME)) for r in org[org.CUST_ROLE == "BROKER"].itertuples()]
def broker_for(name):
    cands = [(len(set(name.split()) & set(b.split())), find(n)) for n, b in brokers if names_agree(name, b)]
    if not cands: return None
    top = max(s for s, _ in cands)
    hits = {r for s, r in cands if s == top}
    return next(iter(hits)) if len(hits) == 1 else None

for r in records[records.sys == "GW_PRODUCER"].itertuples():
    if r.node not in rule_of and (b := broker_for(r.cn)): link(b, r.node, "R9")
for r in records[(records.sys == "BC_BILLING_ACCOUNT") & records.key.isin(agency_accounts)].itertuples():
    if (b := broker_for(r.cn)): link(b, r.node, "R9")

# R7 Payer name matches the insured it pays for, else an organisation of that name
pays_for = (bil[["BillingAccountNumber", "PolicyNumber", "TermNumber"]].drop_duplicates()
            .merge(pol[["PolicyNumber", "TermNumber", "AccountNumber", "AccountName", "PrimaryNamedInsured"]].drop_duplicates(),
                   on=["PolicyNumber", "TermNumber"], how="left"))
for ba_no, g in pays_for.groupby("BillingAccountNumber"):
    node = f"BC_BILLING_ACCOUNT|{ba_no}"
    if node in rule_of: continue
    done = False
    for x in g.dropna(subset=["AccountNumber"]).itertuples():
        if names_agree(cn[node], clean_name(x.AccountName)) or names_agree(cn[node], clean_name(x.PrimaryNamedInsured)):
            link(f"GW_ACCOUNT|{x.AccountNumber}", node, "R7"); done = True; break
    if not done:
        hits = {find(r.node) for r in companies.itertuples() if r.cn == cn[node]}
        if len(hits) == 1: link(next(iter(hits)), node, "R7")

# R10 Same person name with the same employer, phone or e-mail user
people = per.assign(
    nm=per.FIRST_NAME.fillna("").str.upper().str.strip() + " " + per.LAST_NAME.fillna("").str.upper().str.strip(),
    emp=per.EMPLOYER_ZH_ID.map(lambda x: find(f"ZH|{x}") if isinstance(x, str) and f"ZH|{x}" in parent else None),
    ph=per.PHONE.map(lambda x: re.sub(r"\D", "", x)[-10:] if isinstance(x, str) else None),
    eu=per.EMAIL.map(lambda x: x.lower().split("@")[0] if isinstance(x, str) else None))
for _, g in people.groupby("nm"):
    rows = list(g.itertuples())
    for i in range(len(rows)):
        for j in range(i + 1, len(rows)):
            a, b = rows[i], rows[j]
            if (a.emp and a.emp == b.emp) or (a.ph and a.ph == b.ph) or (a.eu and a.eu == b.eu):
                link(f"ZH|{a.ZH_CUST_ID}", f"ZH|{b.ZH_CUST_ID}", "R10")

print({r: sum(1 for l in links if l[0] == r) for r in ["R7", "R8", "R9", "R10"]})

# COMMAND ----------

# DBTITLE 1,Match engine: R5 and R6 suggestions for the BA
# Run after the automatic rules, so only records still in different parties are suggested.
rows = list(companies[companies.cn.notna()].itertuples())
seen = set()
for i in range(len(rows)):
    for j in range(i + 1, len(rows)):
        a, b = rows[i], rows[j]
        ra, rb = find(a.node), find(b.node)
        if ra == rb: continue
        pair = tuple(sorted((ra, rb)))
        if a.cn == b.cn and a.pc != b.pc:
            rule, reason = "R5", "Same cleaned name, different postcode (duplicate with an old address?)"
        elif a.pc and a.pc == b.pc and a.cn != b.cn and one_typo_or_missing_word(a.cn, b.cn):
            rule, reason = "R6", "One typo, a missing word or an abbreviation, same postcode"
        else:
            continue
        if (rule, pair) not in seen:
            seen.add((rule, pair))
            ba_queue.append((rule, a.node, b.node, reason))

print("BA review queue:", pd.Series([q[0] for q in ba_queue]).value_counts().to_dict(), "| total", len(ba_queue))

# COMMAND ----------

# DBTITLE 1,BA review queue and decisions
# Human-in-the-loop: every suggested link is written to silver.ba_review_queue with a decision.
# Demo BA policy (stand-in until a BA reviews): accept R5/R6 duplicates, reject R1/R2 conflicts.
# A decision changed by a BA in the table is kept on re-run (decided_by <> 'DEMO_BA_POLICY').
from pyspark.sql import functions as F
QUEUE = f"{SILVER}.ba_review_queue"
DEMO_POLICY = {"R1": "REJECT", "R2": "REJECT", "R5": "ACCEPT", "R6": "ACCEPT"}
sys_key = lambda n: n.split("|", 1)

# Confidence score for each suggestion (weights and bands in 00_Setup_Config)
pc_of  = {n: _nz(v) for n, v in zip(records.node, records.pc)}
reg_of = {n: _nz(v) for n, v in zip(records.node, records.reg)}
town_of = {f"ZH|{k}": _nz(t) for k, t in zip(org.ZH_CUST_ID, org.TOWN)}

def _score(a, b):
    na, nb = cn.get(a) or "", cn.get(b) or ""
    sim = round(1 - edit_distance(na, nb) / max(len(na), len(nb)), 3) if na and nb else 0.0
    pc_m = bool(pc_of.get(a)) and pc_of.get(a) == pc_of.get(b)
    reg_m = bool(reg_of.get(a)) and reg_of.get(a) == reg_of.get(b)
    w = BA_SCORE_WEIGHTS
    conf = round(w["name"] * sim + w["postcode"] * pc_m + w["company_no"] * reg_m, 3)
    band = "HIGH" if conf >= BA_CONFIDENCE_BANDS["HIGH"] else "MEDIUM" if conf >= BA_CONFIDENCE_BANDS["MEDIUM"] else "LOW"
    return {"name_similarity": sim, "postcode_match": pc_m, "company_no_match": reg_m,
            "match_confidence": conf, "confidence_band": band}

queue = pd.DataFrame([{
    "review_id": hashlib.sha1(f"{rule}|{a}|{b}".encode()).hexdigest()[:16],
    "rule": rule, "reason": reason,
    "record_a_system": sys_key(a)[0], "record_a_key": sys_key(a)[1], "record_a_name": cn.get(a),
    "record_b_system": sys_key(b)[0], "record_b_key": sys_key(b)[1], "record_b_name": cn.get(b),
    **_score(a, b),
    "ba_decision": DEMO_POLICY[rule], "decided_by": "DEMO_BA_POLICY"} for rule, a, b, reason in ba_queue])

if spark.catalog.tableExists(QUEUE):  # keep decisions a BA has already made
    kept = spark.table(QUEUE).filter("decided_by <> 'DEMO_BA_POLICY'").select("review_id", "ba_decision", "decided_by").toPandas()
    queue = queue.merge(kept, on="review_id", how="left", suffixes=("", "_ba"))
    queue["ba_decision"] = queue.ba_decision_ba.fillna(queue.ba_decision)
    queue["decided_by"] = queue.decided_by_ba.fillna(queue.decided_by)
    queue = queue.drop(columns=["ba_decision_ba", "decided_by_ba"])

# AI suggestion: advice for the BA only. ba_decision above comes from the BA or DEMO_BA_POLICY, never from the AI.
# A suggestion already made for a review_id is kept, so the advice does not change between runs.
import json
ai = pd.DataFrame(columns=["review_id", "ai_suggestion", "ai_reason"])
if spark.catalog.tableExists(QUEUE) and "ai_suggestion" in spark.table(QUEUE).columns:
    ai = spark.table(QUEUE).filter("ai_suggestion IS NOT NULL").select(*ai.columns).toPandas()

def _desc(n):
    s, k = sys_key(n)
    v = lambda x: x if x else "unknown"
    return (f"{s} record {k}: name {v(cn.get(n))}, postcode {v(pc_of.get(n))}, "
            f"company number {v(reg_of.get(n))}, town {v(town_of.get(n))}")

todo = queue[~queue.review_id.isin(ai.review_id)]
if len(todo):
    prompts = pd.DataFrame({"review_id": todo.review_id, "prompt": [
        "You advise a business analyst at a UK commercial insurer who decides whether two source records are the same company. "
        f"Match rule {r.rule}: {r.reason}.\nRecord A - {_desc(f'{r.record_a_system}|{r.record_a_key}')}\n"
        f"Record B - {_desc(f'{r.record_b_system}|{r.record_b_key}')}\n"
        "Suggest ACCEPT if they are the same company, otherwise REJECT. A different company number means different "
        "companies (for example a parent number on a subsidiary). Reply with JSON only: "
        '{"suggestion": "ACCEPT" or "REJECT", "reason": "<one sentence>"}'
        for r in todo.itertuples()]})
    try:
        spark.createDataFrame(prompts).createOrReplaceTempView("ba_ai_input")
        out = spark.sql(f"""SELECT review_id, ai_query('{AI_MODEL}', prompt, modelParameters => named_struct('temperature', 0.0),
                                                   failOnError => false).result AS response FROM ba_ai_input""").toPandas()
        def _parse(txt):
            try:
                j = json.loads(re.search(r"\{.*\}", txt or "", re.S).group(0))
                s = re.search(r"ACCEPT|REJECT", str(j.get("suggestion", "")).upper())
                return (s.group(0) if s else None, str(j.get("reason", "")).strip() or None)
            except Exception:
                return (None, None)
        out[["ai_suggestion", "ai_reason"]] = out.response.map(_parse).tolist()
        ai = pd.concat([ai, out[["review_id", "ai_suggestion", "ai_reason"]]], ignore_index=True)
    except Exception as e:  # advice only: never stop the build because the model is unavailable
        print(f"WARNING: AI suggestion skipped ({str(e)[:200]})")
queue = queue.merge(ai, on="review_id", how="left")
queue[["ai_suggestion", "ai_reason"]] = queue[["ai_suggestion", "ai_reason"]].astype(object).where(queue[["ai_suggestion", "ai_reason"]].notna(), None)

(spark.createDataFrame(queue)
    .withColumn("name_similarity", F.col("name_similarity").cast("decimal(4,3)"))
    .withColumn("postcode_match", F.col("postcode_match").cast("boolean"))
    .withColumn("company_no_match", F.col("company_no_match").cast("boolean"))
    .withColumn("match_confidence", F.col("match_confidence").cast("decimal(4,3)"))
    .withColumn("ai_suggestion", F.col("ai_suggestion").cast("string"))
    .withColumn("ai_reason", F.col("ai_reason").cast("string"))
    .withColumn("decided_at", F.current_timestamp())
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(QUEUE))
for col, cmt in [("name_similarity", "1 - edit distance / longer length of the two cleaned names (0-1)"),
                 ("match_confidence", "Weighted score: 0.5 name_similarity + 0.3 postcode_match + 0.2 company_no_match (BA_SCORE_WEIGHTS)"),
                 ("confidence_band", "HIGH >= 0.85, MEDIUM >= 0.65, else LOW"),
                 ("ai_suggestion", f"Advice only from {AI_MODEL} (ACCEPT/REJECT); never sets ba_decision"),
                 ("ai_reason", "One-sentence reason for ai_suggestion")]:
    spark.sql(f"ALTER TABLE {QUEUE} ALTER COLUMN {col} COMMENT '{cmt}'")
spark.sql(f"COMMENT ON TABLE {QUEUE} IS 'Silver: links suggested by match rules R1/R2 (name conflicts) and R5/R6 (possible duplicates) for BA review. ba_decision = ACCEPT or REJECT; only ACCEPT links are made in party_xref. match_confidence scores each suggestion; ai_suggestion is advice only.'")

# Apply accepted links
for r in queue[queue.ba_decision == "ACCEPT"].itertuples():
    link(f"{r.record_a_system}|{r.record_a_key}", f"{r.record_b_system}|{r.record_b_key}", f"BA review ({r.rule})")

display(spark.table(QUEUE).groupBy("rule", "ba_decision").count().orderBy("rule"))

# COMMAND ----------

# DBTITLE 1,Build and write silver.party_xref
# One party per connected group of records; party_id is stable while the group's members are unchanged.
records["root"] = records.node.map(find)
anchor = records.groupby("root").node.min()
records["party_id"] = records.root.map(lambda r: "PTY-" + hashlib.sha1(anchor[r].encode()).hexdigest()[:10].upper())
records["match_rule"] = records.node.map(lambda n: rule_of.get(n, "NO MATCH (new party)"))

# Confidence of the rule that linked each record (MATCH_CONFIDENCE in 00_Setup_Config)
def _confidence(rule):
    if rule.startswith("BA review"): return MATCH_CONFIDENCE["BA"]
    if rule.startswith("NO MATCH"):  return MATCH_CONFIDENCE["NO MATCH"]
    return MATCH_CONFIDENCE[rule]
records["match_confidence"] = records.match_rule.map(lambda r: _confidence(r)[0])
records["confidence_basis"] = records.match_rule.map(lambda r: _confidence(r)[1])

xref = records.rename(columns={"sys": "source_system", "key": "source_key", "kind": "party_type"})[
    ["source_system", "source_key", "party_id", "party_type", "match_rule", "match_confidence", "confidence_basis"]]

# FIRST and SAP IDs: each ID takes the party of the Z Horizon record that holds it (duplicates included)
is_zh = records.sys.eq("ZH")
zh_party = dict(zip(records.loc[is_zh, "key"], records.loc[is_zh, "party_id"]))
zh_type = dict(zip(zh.ZH_CUST_ID, zh.RECORD_TYPE))
zh_conf = dict(zip(records.loc[is_zh, "key"], zip(records.loc[is_zh, "match_confidence"], records.loc[is_zh, "confidence_basis"])))
id_rows = []
for col, system in [("FIRST_CLIENT_ID", "FIRST"), ("SAP_BP_ID", "SAP")]:
    for r in zh[zh[col].notna()][["ZH_CUST_ID", col]].drop_duplicates(col).itertuples(index=False):
        id_rows.append({"source_system": system, "source_key": r[1], "party_id": zh_party[r[0]],
                        "party_type": zh_type[r[0]], "match_rule": "ID held on Z Horizon record",
                        "match_confidence": zh_conf[r[0]][0], "confidence_basis": f"ID on Z Horizon record ({zh_conf[r[0]][1]})"})
xref = pd.concat([xref, pd.DataFrame(id_rows)], ignore_index=True)

XREF = f"{SILVER}.party_xref"
(spark.createDataFrame(xref).withColumn("match_confidence", F.col("match_confidence").cast("decimal(4,3)"))
    .withColumn("_matched_at", F.current_timestamp())
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(XREF))
spark.sql(f"COMMENT ON TABLE {XREF} IS 'Silver: one row per source key (Z Horizon record, Guidewire account, producer code, BillingCenter account, FIRST and SAP ID) with the resolved party_id. Key: source_system, source_key.'")
print(f"Wrote {len(xref):,} rows to {XREF}")

# COMMAND ----------

# DBTITLE 1,Matching summary and checks
x = spark.table(XREF)
checks = {
    "party_xref rows (guide: 2,328)":            x.count(),
    "duplicate source keys (expect 0)":         x.groupBy("source_system", "source_key").count().filter("count > 1").count(),
    "organisation parties (guide: 536)":       x.filter("party_type = 'ORGANISATION'").select("party_id").distinct().count(),
    "person parties (guide: 438)":             x.filter("party_type = 'PERSON'").select("party_id").distinct().count(),
    "parties with mixed types (expect 0)":     x.groupBy("party_id").agg(F.countDistinct("party_type").alias("t")).filter("t > 1").count(),
    "BA suggestions":                          spark.table(QUEUE).count(),
}
display(spark.createDataFrame([(k, int(v)) for k, v in checks.items()], "check string, value long"))
display(x.groupBy("source_system").agg(F.count("*").alias("source_keys"), F.countDistinct("party_id").alias("parties")).orderBy("source_system"))
display(x.groupBy("match_rule", "match_confidence", "confidence_basis").count().orderBy("match_rule"))
display(spark.table(QUEUE).select("rule", "record_a_name", "record_b_name", "name_similarity", "postcode_match", "company_no_match",
                                  "match_confidence", "confidence_band", "ai_suggestion", "ai_reason", "ba_decision", "decided_by").orderBy("rule"))