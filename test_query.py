import json
from sanskriti_api import SanskritiAPI

def main():
    with open("session.json", "r") as f:
        session = json.load(f)
    
    jwt = session["jwt"]
    user_id = session["user_id"]
    mobile = session["mobile"]
    device_id = session["device_id"]
    
    api = SanskritiAPI(jwt_token=jwt, user_id=user_id)
    
    # Let's call get_basic_data for course 356
    print("Fetching basic data for course 356...")
    payload = {"user_id": user_id, "id": "356"}
    res = api.call_api("courses/exam/get_basic_data", payload)
    print("Response Status:", res.get("status"))
    print("Response Message:", res.get("message"))
    if res.get("status"):
        print("Course Title:", res.get("data", {}).get("title"))
        print("Tiles:", json.dumps(res.get("data", {}).get("tiles"), indent=2))
    else:
        print("Full response:", json.dumps(res, indent=2))

if __name__ == "__main__":
    main()
