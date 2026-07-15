import os
import json
import re
import sys
import base64
from sanskriti_api import SanskritiAPI
from Crypto.Cipher import AES

# Load session configuration
def load_session():
    if os.path.exists("session.json"):
        with open("session.json", "r") as f:
            return json.load(f)
    print("Error: session.json not found!")
    sys.exit(1)

# Decrypt meta link utility
def decrypt_meta_link(meta_encrypted, token):
    try:
        token_parts = token.split("_")
        val = int(token_parts[2]) + 200000
        j = f"0_0_{val}"
        
        j_parts = j.split("_")
        third_part = j_parts[2][:16]
        
        key_alphabet = "!*@#)($^%1fgv&C="
        key = "".join([key_alphabet[int(c)] for c in third_part]).encode('utf-8')
        
        iv_alphabet = r"?\:><{}@#Vjekl/4"
        iv = "".join([iv_alphabet[int(c)] for c in third_part]).encode('utf-8')
        
        encrypted_base64 = meta_encrypted.split(":")[0]
        ciphertext = base64.b64decode(encrypted_base64)
        
        cipher = AES.new(key, AES.MODE_CBC, iv)
        decrypted_bytes = cipher.decrypt(ciphertext)
        
        decrypted_str = decrypted_bytes.decode('utf-8', errors='ignore').strip()
        start_idx = decrypted_str.find("{")
        end_idx = decrypted_str.rfind("}")
        if start_idx != -1 and end_idx != -1:
            decrypted_str = decrypted_str[start_idx:end_idx+1]
        return json.loads(decrypted_str)
    except Exception as e:
        return {"error": str(e)}

# Extract stream ID from live stream link
def extract_stream_id(url):
    # Match T_<digits> or similar
    match = re.search(r'T_\d+', url)
    if match:
        return match.group(0)
    return None

def main():
    if len(sys.argv) < 2:
        print("Usage: python extract_by_live_link.py <live_stream_link>")
        sys.exit(1)
        
    live_link = sys.argv[1]
    stream_id = extract_stream_id(live_link)
    if not stream_id:
        print(f"Could not extract stream ID (e.g. T_12345) from URL: {live_link}")
        sys.exit(1)
        
    print(f"Extracted stream ID to match: {stream_id}")
    
    session = load_session()
    jwt = session.get("jwt")
    user_id = session.get("user_id")
    device_id = session.get("device_id")
    mobile = session.get("mobile")
    
    if not jwt or not user_id:
        print("Error: JWT or User ID is missing in session.json! Please log in first.")
        sys.exit(1)
        
    api = SanskritiAPI(jwt_token=jwt, user_id=user_id)
    course_id = "356"  # Course ID specified by the user
    
    print(f"Fetching subjects for course {course_id}...")
    sub_payload = {
        "user_id": user_id,
        "id": course_id,
        "layer": "1",
        "tileId": "0"
    }
    sub_res = api.call_api("courses/exam/get_video_data", sub_payload)
    if not sub_res.get("status"):
        print("Error fetching subjects:", sub_res.get("message"))
        sys.exit(1)
        
    subjects = sub_res.get("data", {}).get("list", [])
    print(f"Found {len(subjects)} subjects. Searching for matching lecture...")
    
    match_found = False
    
    for sub in subjects:
        sub_id = sub.get("id")
        sub_title = sub.get("title")
        print(f"Searching subject: {sub_title} (ID: {sub_id})...")
        
        chap_payload = {
            "user_id": user_id,
            "id": course_id,
            "layer": "2",
            "subject_id": sub_id
        }
        chap_res = api.call_api("courses/exam/get_video_data", chap_payload)
        if not chap_res.get("status"):
            continue
            
        chapters = chap_res.get("data", {}).get("list", [])
        for chap in chapters:
            chap_id = chap.get("id")
            chap_title = chap.get("title")
            
            lec_payload = {
                "user_id": user_id,
                "id": course_id,
                "layer": "3",
                "topic_id": chap_id
            }
            lec_res = api.call_api("courses/exam/get_video_data", lec_payload)
            if not lec_res.get("status"):
                continue
                
            lectures = lec_res.get("data", {}).get("list", [])
            for lec in lectures:
                lec_id = lec.get("id")
                lec_title = lec.get("title")
                dfile_url = lec.get("dfile_url", "")
                token = lec.get("token", "")
                
                # Check if stream ID matches dfile_url or token or if we can resolve it
                if stream_id in dfile_url or stream_id in token:
                    print(f"\n✨ FOUND MATCHING LECTURE! ✨")
                    print(f"Subject: {sub_title}")
                    print(f"Chapter: {chap_title}")
                    print(f"Lecture Title: {lec_title}")
                    print(f"Lecture ID: {lec_id}")
                    print(f"Token: {token}")
                    print("Resolving links...")
                    
                    dist_payload = {
                        "name": token,
                        "course_id": course_id,
                        "tile_id": "0",
                        "type": "video",
                        "device_id": device_id,
                        "device_type": "1",
                        "mobile": mobile
                    }
                    dist_res = api.call_api("video_file_uploader/get_dist_links", dist_payload)
                    if not dist_res.get("status"):
                        print(f"API Error resolving links: {dist_res.get('message')}")
                        continue
                        
                    data = dist_res.get("data", {})
                    meta = data.get("meta", "")
                    if not meta:
                        print("No meta links found in response.")
                        continue
                        
                    decrypted = decrypt_meta_link(meta, token)
                    if "error" in decrypted:
                        print(f"Decryption error: {decrypted['error']}")
                        continue
                        
                    print("\n--- Playback Stream Links ---")
                    for link in decrypted.get("link", []):
                        print(f"Quality: {link.get('title')}p | URL: {link.get('url')}")
                        
                    print("\n--- Direct Download Links ---")
                    for dl in decrypted.get("download", []):
                        print(f"Quality: {dl.get('title')}p | MP4 URL: {dl.get('download')} | Key: {dl.get('key')}")
                    
                    # Update file links.txt
                    with open("links.txt", "a", encoding="utf-8") as lf:
                        lf.write(f"\n--- Resolved from Live Link ({stream_id}) ---\n")
                        lf.write(f"Subject: {sub_title}\n")
                        lf.write(f"Chapter: {chap_title}\n")
                        lf.write(f"Lecture: {lec_title}\n")
                        for link in decrypted.get("link", []):
                            lf.write(f"Quality: {link.get('title')}p M3U8 Link: {link.get('url')}\n")
                        for dl in decrypted.get("download", []):
                            lf.write(f"Quality: {dl.get('title')}p Encrypted MP4 Link: {dl.get('download')}\n")
                            lf.write(f"Decryption Key: {dl.get('key')}\n")
                        lf.write("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n")
                    
                    print(f"\nLinks appended to links.txt successfully!")
                    match_found = True
                    break
            if match_found:
                break
        if match_found:
            break
            
    if not match_found:
        print(f"\n❌ No matching lecture found for stream ID: {stream_id} in Course 356.")

if __name__ == "__main__":
    main()
