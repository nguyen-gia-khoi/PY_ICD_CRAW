import aiohttp
import asyncio
import json
import requests
import os

CLIENT_ID = "06c9bae6-0f5a-4772-b0dc-30ba451b44c9_d2afdeae-16dc-4b49-976f-f37e94209fec"
CLIENT_SECRET = "OE82RPx5ldzgq9Uh/EMHsQUUW3BE1QKNamWijL8OPw4="
OUTPUT_FILE = "icd11_skin_incremental.jsonl"
MAX_CONCURRENCY = 10

# ================== TOKEN ==================
def get_token():
    token_url = "https://icdaccessmanagement.who.int/connect/token"
    data = {
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
        "scope": "icdapi_access",
        "grant_type": "client_credentials"
    }
    r = requests.post(token_url, data=data)
    if r.status_code != 200:
        raise Exception(f"❌ Failed to get token: {r.status_code} {r.text}")
    return r.json()["access_token"]

# ================== LOAD VISITED ==================
def load_visited():
    """Đọc lại file JSONL để biết node nào đã crawl"""
    visited = {}
    if os.path.exists(OUTPUT_FILE):
        with open(OUTPUT_FILE, "r", encoding="utf-8") as f:
            for line in f:
                try:
                    node = json.loads(line.strip())
                    visited[node["id"]] = node
                except:
                    continue
    return visited

# ================== SAVE ==================
def save_incremental(data):
    """Lưu incremental từng node ra file JSONL"""
    with open(OUTPUT_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(data, ensure_ascii=False) + "\n")

# ================== SORT ==================
def sort_by_level(node):
    """Đệ quy sắp xếp children, foundationChildElsewhere, residuals theo level"""
    if "children" in node:
        node["children"] = sorted(node["children"], key=lambda x: x["level"])
        for c in node["children"]:
            sort_by_level(c)
    if "foundationChildElsewhere" in node:
        node["foundationChildElsewhere"] = sorted(node["foundationChildElsewhere"], key=lambda x: x["level"])
        for fc in node["foundationChildElsewhere"]:
            sort_by_level(fc)
    if "residuals" in node:
        node["residuals"] = sorted(node["residuals"], key=lambda x: x["level"])
        for r in node["residuals"]:
            sort_by_level(r)

# ================== FETCH ==================
async def fetch_json(session, url, headers, sem):
    async with sem:
        async with session.get(url, headers=headers) as resp:
            if resp.status != 200:
                print(f"⚠️ Lỗi {resp.status} khi lấy {url}")
                return None
            return await resp.json()

async def fetch_residual(entity_id, residual_type, session, headers, level, depth, sem, visited):
    res_id = f"{entity_id}/{residual_type}"
    if res_id in visited:  # skip nếu đã có
        return visited[res_id]

    url = f"https://id.who.int/icd/release/11/2025-01/mms/{entity_id}/{residual_type}"
    print(f"{'  ' * depth}➡️ Residual {residual_type} cho {entity_id} (level {level})...")

    data = await fetch_json(session, url, headers, sem)
    if not data:
        return None

    code_value = data.get("code") if data.get("classKind") == "category" else None
    entity_data = {
        "id": res_id,
        "level": level,
        "code": code_value,
        "title": data.get("title", {}).get("@value", ""),
        "definition": data.get("definition", {}).get("@value", ""),
        "children": [],
        "foundationChildElsewhere": [],
        "residuals": []
    }
    save_incremental(entity_data)
    visited[res_id] = entity_data
    return entity_data

async def fetch_entity(entity_id, session, headers, level="1", depth=0, sem=None, visited=None):
    # Nếu node đã có thì clone lại (không request nữa)
    if entity_id in visited:
        cached = visited[entity_id]
        entity_data = {
            "id": cached["id"],
            "level": level,
            "code": cached["code"],
            "title": cached["title"],
            "definition": cached["definition"],
            "children": [],
            "foundationChildElsewhere": [],
            "residuals": []
        }
        return entity_data

    # Crawl node mới
    url = f"https://id.who.int/icd/release/11/2025-01/mms/{entity_id}"
    print(f"{'  ' * depth}🚀 Crawling {entity_id} (level {level})...")

    data = await fetch_json(session, url, headers, sem)
    if not data:
        return None

    code_value = data.get("code") if data.get("classKind") == "category" else None
    entity_data = {
        "id": entity_id,
        "level": level,
        "code": code_value,
        "title": data.get("title", {}).get("@value", ""),
        "definition": data.get("definition", {}).get("@value", ""),
        "children": [],
        "foundationChildElsewhere": [],
        "residuals": []
    }

    save_incremental(entity_data)
    visited[entity_id] = entity_data

    # tạo task song song cho children và foundationChildElsewhere
    tasks = []
    for idx, child in enumerate(data.get("child", []), start=1):
        child_id = child.split("/")[-1]
        child_level = f"{level}.{idx}"
        tasks.append(fetch_entity(child_id, session, headers, child_level, depth + 1, sem, visited))

    for idx, fc in enumerate(data.get("foundationChildElsewhere", []), start=1):
        ref_url = fc.get("linearizationReference")
        if ref_url:
            ref_id = ref_url.split("/")[-1]
            fc_level = f"{level}.F{idx}"
            tasks.append(fetch_entity(ref_id, session, headers, fc_level, depth + 1, sem, visited))

    results = await asyncio.gather(*tasks, return_exceptions=True)
    for r in results:
        if isinstance(r, dict):
            if r["level"].startswith(level + ".F"):
                entity_data["foundationChildElsewhere"].append(r)
            else:
                entity_data["children"].append(r)

    # residuals
    residuals = []
    for r_idx, r_type in enumerate(["unspecified", "other"], start=1):
        res_level = f"{level}.{len(entity_data['children']) + len(entity_data['foundationChildElsewhere']) + r_idx}"
        res = await fetch_residual(entity_id, r_type, session, headers, res_level, depth + 1, sem, visited)
        if res:
            residuals.append(res)
    entity_data["residuals"] = residuals

    return entity_data

# ================== MAIN ==================
async def main():
    token = get_token()
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "API-Version": "v2",
        "Accept-Language": "en"
    }

    visited = load_visited()
    sem = asyncio.Semaphore(MAX_CONCURRENCY)

    async with aiohttp.ClientSession() as session:
        start_id = "1639304259"  # Diseases of the skin
        print(f"🚀 Bắt đầu crawl ICD-11 MMS từ entity {start_id}...")

        tree = await fetch_entity(start_id, session, headers, level="1", sem=sem, visited=visited)

        # Sort toàn bộ cây theo level
        sort_by_level(tree)

        with open("icd11_skin_tree.json", "w", encoding="utf-8") as f:
            json.dump(tree, f, ensure_ascii=False, indent=2)

        print(f"✅ Crawl xong\n- File incremental: {OUTPUT_FILE}\n- File tree: icd11_skin_tree.json")

if __name__ == "__main__":
    asyncio.run(main())
