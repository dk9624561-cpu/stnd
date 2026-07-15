import os
import json
import sys
import base64
from sanskriti_api import SanskritiAPI
from Crypto.Cipher import AES

# CONFIG FILE PATH
CONFIG_FILE = "session.json"

def clear_screen():
    os.system('cls' if os.name == 'nt' else 'clear')

def print_header(title):
    print("\033[95m" + "="*60)
    print(f" {title.center(58)} ")
    print("="*60 + "\033[0m")

def load_config():
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, "r") as f:
                data = json.load(f)
            # Normalize keys to support active session.json format
            if "user_data" in data and isinstance(data["user_data"], dict):
                if "name" in data["user_data"] and not data.get("user_name"):
                    data["user_name"] = data["user_data"]["name"]
            
            # Ensure required keys exist
            defaults = {
                "mobile": "9229132524",
                "device_id": "315811b043a633cb",
                "jwt": "",
                "user_id": "",
                "user_name": ""
            }
            for k, v in defaults.items():
                if k not in data:
                    data[k] = v
            return data
        except Exception:
            pass

    return {
        "mobile": "9229132524",
        "device_id": "315811b043a633cb",
        "jwt": "",
        "user_id": "",
        "user_name": ""
    }

def save_config(config):
    with open(CONFIG_FILE, "w") as f:
        json.dump(config, f, indent=2)

# --- Decryption Utilities ---
def decrypt_meta_link(meta_encrypted, token):
    try:
        token_parts = token.split("_")
        val = int(token_parts[2]) + 200000
        j = f"0_0_{val}"
        
        j_parts = j.split("_")
        third_part = j_parts[2][:16]
        
        # Spec KEY
        key_alphabet = "!*@#)($^%1fgv&C="
        key = "".join([key_alphabet[int(c)] for c in third_part]).encode('utf-8')
        
        # Spec IV
        iv_alphabet = "?\:><{}@#Vjekl/4"
        iv = "".join([iv_alphabet[int(c)] for c in third_part]).encode('utf-8')
        
        # AES Decrypt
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

# --- Bot Actions ---
def configure_device():
    config = load_config()
    print_header("CONFIGURE DEVICE & MOBILE")
    print(f"Current Mobile: {config.get('mobile')}")
    print(f"Current Device ID: {config.get('device_id')}")
    print("-" * 60)
    
    new_mobile = input("Enter Mobile Number (Press Enter to keep current): ").strip()
    if new_mobile:
        config["mobile"] = new_mobile
        
    new_device_id = input("Enter Device ID (Press Enter to keep current): ").strip()
    if new_device_id:
        config["device_id"] = new_device_id
        
    save_config(config)
    print("\033[92mConfiguration updated successfully!\033[0m")
    input("\nPress Enter to return to Menu...")

def send_reset_otp():
    config = load_config()
    client = SanskritiAPI()
    payload = {
        "mobile": config["mobile"],
        "otp": ""
    }
    print_header("SEND RESET PASSWORD OTP")
    print(f"Sending OTP to {config['mobile']}...")
    response = client.call_api("user/Mobile_auth/send_verification_otp_reset_password", payload)
    
    if response.get("status"):
        print(f"\033[92mSuccess: {response.get('message')}\033[0m")
    else:
        print(f"\033[91mFailed: {response.get('message')}\033[0m")
    input("\nPress Enter to return to Menu...")

def verify_otp_and_reset():
    config = load_config()
    client = SanskritiAPI()
    print_header("VERIFY OTP & SET NEW PASSWORD")
    
    otp = input("Enter the OTP received on your mobile: ").strip()
    new_password = input("Enter new password (e.g. Sanskriti@123): ").strip()
    
    if not otp or not new_password:
        print("\033[91mError: OTP and password cannot be empty!\033[0m")
        input("\nPress Enter to return to Menu...")
        return
        
    # Step 1: Verify OTP
    print("\nVerifying OTP...")
    verify_payload = {"mobile": config["mobile"], "otp": otp}
    verify_response = client.call_api("user/Mobile_auth/send_verification_otp_reset_password", verify_payload)
    
    if not verify_response.get("status"):
        print(f"\033[91mOTP Verification Failed: {verify_response.get('message')}\033[0m")
        input("\nPress Enter to return to Menu...")
        return
    print("\033[92mOTP Verified successfully.\033[0m")
    
    # Step 2: Reset Password
    print("\nUpdating password...")
    reset_payload = {
        "c_code": "+91",
        "otp": otp,
        "mobile": config["mobile"],
        "password": new_password
    }
    reset_response = client.call_api("user/registration/update_password_via_otp", reset_payload)
    if reset_response.get("status"):
        print(f"\033[92mSuccess: Password updated successfully to: {new_password}\033[0m")
    else:
        print(f"\033[91mFailed to update password: {reset_response.get('message')}\033[0m")
    input("\nPress Enter to return to Menu...")

def password_login():
    config = load_config()
    client = SanskritiAPI()
    print_header("PASSWORD LOGIN")
    password = input("Enter your Password: ").strip()
    
    if not password:
        print("\033[91mPassword cannot be empty!\033[0m")
        input("\nPress Enter to return to Menu...")
        return
        
    # Login payload using device_type 3 (Web) to bypass mobile locking restrictions
    payload = {
        "c_code": "+91",
        "mobile": config["mobile"],
        "password": password,
        "is_social": "0",
        "social_type": "0",
        "social_tokken": "0",
        "device_type": "3",  # Web type login
        "location": "",
        "device_id": config["device_id"],
        "device_tokken": "",
        "appversion": "38"
    }
    
    print("\nAuthenticating with server...")
    response = client.call_api("user/registration/login_authentication_new", payload)
    
    if response.get("status"):
        data = response.get("data", {})
        jwt = data.get("jwt")
        user_data = data.get("user_data", {})
        user_id = user_data.get("id")
        user_name = user_data.get("name")
        
        config["jwt"] = jwt
        config["user_id"] = user_id
        config["user_name"] = user_name
        save_config(config)
        
        print(f"\033[92mAuthentication Successful! Welcome, {user_name} (User ID: {user_id})\033[0m")
    else:
        print(f"\033[91mLogin Failed: {response.get('message')}\033[0m")
    input("\nPress Enter to return to Menu...")

def list_courses():
    config = load_config()
    if not config.get("jwt") or not config.get("user_id"):
        print("\033[91mError: You must login first!\033[0m")
        input("\nPress Enter...")
        return
        
    client = SanskritiAPI(jwt_token=config["jwt"], user_id=config["user_id"])
    print_header("MY PURCHASED COURSES")
    print("Fetching enrolled courses list...")
    
    payload = {"user_id": config["user_id"]}
    response = client.call_api("courses/my_courses/get_list_of_my_courses", payload)
    
    if response.get("status"):
        course_list = response.get("data", {}).get("course_list", [])
        if not course_list:
            print("No purchased courses found.")
        else:
            for idx, course in enumerate(course_list, 1):
                print(f"[{idx}] Course Title: \033[96m{course.get('title')}\033[0m")
                print(f"    Course ID: {course.get('id')}")
                print(f"    Validity: {course.get('validity')}")
                print("-" * 60)
            
            # Sub-menu to open a course
            try:
                choice = input("Enter course index to open (or press Enter to exit): ").strip()
                if choice:
                    selected_course = course_list[int(choice) - 1]
                    open_course(selected_course.get("id"), selected_course.get("title"))
            except (ValueError, IndexError):
                print("\033[91mInvalid selection.\033[0m")
    else:
        print(f"\033[91mFailed to load courses: {response.get('message')}\033[0m")
    input("\nPress Enter...")

def open_course(course_id, course_title):
    config = load_config()
    client = SanskritiAPI(jwt_token=config["jwt"], user_id=config["user_id"])
    
    while True:
        clear_screen()
        print_header(f"COURSE: {course_title}")
        print("Loading tabs (details, video classes, pdf notes)...")
        
        basic_payload = {"user_id": config["user_id"], "id": course_id}
        basic_response = client.call_api("courses/exam/get_basic_data", basic_payload)
        
        if not basic_response.get("status"):
            print("\033[91mError loading course content.\033[0m")
            input("\nPress Enter to return...")
            return
            
        tiles = basic_response.get("data", {}).get("tiles", [])
        
        # Display tabs
        valid_tiles = []
        print("\nSelect Tab:")
        for idx, tile in enumerate(tiles, 1):
            name = tile.get("tile_name")
            t_type = tile.get("type")
            print(f"[{idx}] {name} ({t_type.upper()})")
            valid_tiles.append(tile)
            
        print("[0] Back to Courses")
        
        try:
            choice = input("\nEnter choice: ").strip()
            if choice == "0" or not choice:
                break
            
            selected_tile = valid_tiles[int(choice) - 1]
            t_type = selected_tile.get("type")
            
            if t_type in ["video", "pdf"]:
                view_subjects(course_id, t_type)
            else:
                print("\nCourse description / detail view is loaded in background.")
                input("\nPress Enter...")
        except (ValueError, IndexError):
            print("\033[91mInvalid option.\033[0m")
            input("\nPress Enter...")

def view_subjects(course_id, tile_type):
    config = load_config()
    client = SanskritiAPI(jwt_token=config["jwt"], user_id=config["user_id"])
    
    endpoint = "courses/exam/get_video_data" if tile_type == "video" else "courses/exam/get_pdf_data"
    payload = {
        "user_id": config["user_id"],
        "id": course_id,
        "layer": "1",
        "tileId": "0"
    }
    
    while True:
        clear_screen()
        print_header(f"SUBJECTS / CHAPTERS ({tile_type.upper()})")
        print("Fetching subjects list...")
        response = client.call_api(endpoint, payload)
        
        if not response.get("status"):
            print("\033[91mFailed to load subjects.\033[0m")
            input("\nPress Enter...")
            return
            
        sub_list = response.get("data", {}).get("list", [])
        if not sub_list:
            print("No subjects found.")
            input("\nPress Enter...")
            return
            
        for idx, sub in enumerate(sub_list, 1):
            print(f"[{idx}] Subject Name: \033[96m{sub.get('title')}\033[0m (ID: {sub.get('id')})")
            
        print("[0] Back")
        
        try:
            choice = input("\nEnter choice: ").strip()
            if choice == "0" or not choice:
                break
            selected_sub = sub_list[int(choice) - 1]
            view_chapters(course_id, selected_sub.get("id"), selected_sub.get("title"), tile_type)
        except (ValueError, IndexError):
            print("\033[91mInvalid option.\033[0m")
            input("\nPress Enter...")

def view_chapters(course_id, subject_id, subject_title, tile_type):
    config = load_config()
    client = SanskritiAPI(jwt_token=config["jwt"], user_id=config["user_id"])
    
    endpoint = "courses/exam/get_video_data" if tile_type == "video" else "courses/exam/get_pdf_data"
    payload = {
        "user_id": config["user_id"],
        "id": course_id,
        "layer": "2",
        "subject_id": subject_id
    }
    
    while True:
        clear_screen()
        print_header(f"CHAPTERS - {subject_title}")
        print("Fetching chapters list...")
        response = client.call_api(endpoint, payload)
        
        if not response.get("status"):
            print("\033[91mFailed to load chapters.\033[0m")
            input("\nPress Enter...")
            return
            
        chap_list = response.get("data", {}).get("list", [])
        if not chap_list:
            print("No chapters found.")
            input("\nPress Enter...")
            return
            
        for idx, chap in enumerate(chap_list, 1):
            print(f"[{idx}] Chapter Name: \033[96m{chap.get('title')}\033[0m (ID: {chap.get('id')})")
            
        print("[0] Back")
        
        try:
            choice = input("\nEnter choice: ").strip()
            if choice == "0" or not choice:
                break
            selected_chap = chap_list[int(choice) - 1]
            view_lectures(course_id, selected_chap.get("id"), selected_chap.get("title"), tile_type)
        except (ValueError, IndexError):
            print("\033[91mInvalid option.\033[0m")
            input("\nPress Enter...")

def view_lectures(course_id, topic_id, topic_title, tile_type):
    config = load_config()
    client = SanskritiAPI(jwt_token=config["jwt"], user_id=config["user_id"])
    
    endpoint = "courses/exam/get_video_data" if tile_type == "video" else "courses/exam/get_pdf_data"
    payload = {
        "user_id": config["user_id"],
        "id": course_id,
        "layer": "3",
        "topic_id": topic_id
    }
    
    while True:
        clear_screen()
        print_header(f"LECTURES - {topic_title}")
        print("Fetching lectures list...")
        response = client.call_api(endpoint, payload)
        
        if not response.get("status"):
            print("\033[91mFailed to load lectures.\033[0m")
            input("\nPress Enter...")
            return
            
        lec_list = response.get("data", {}).get("list", [])
        if not lec_list:
            print("No lectures / files found inside this topic.")
            input("\nPress Enter...")
            return
            
        for idx, lec in enumerate(lec_list, 1):
            print(f"[{idx}] Title: \033[92m{lec.get('title')}\033[0m")
            if tile_type == "video":
                print(f"    Token: {lec.get('token')} | Remaining Time: {lec.get('remaining_time')} sec")
            else:
                print(f"    Download URL: {lec.get('file_url')}")
            print("-" * 60)
            
        print("[0] Back")
        
        try:
            choice = input("\nEnter lecture index to play/decrypt (or 0 to go back): ").strip()
            if choice == "0" or not choice:
                break
            
            selected_lec = lec_list[int(choice) - 1]
            if tile_type == "video":
                fetch_video_play_links(course_id, selected_lec.get("id"), selected_lec.get("token"))
            else:
                print(f"\nPDF Download URL:\n{selected_lec.get('file_url')}")
                input("\nPress Enter...")
        except (ValueError, IndexError):
            print("\033[91mInvalid option.\033[0m")
            input("\nPress Enter...")

def fetch_video_play_links(course_id, lecture_id, token):
    config = load_config()
    client = SanskritiAPI(jwt_token=config["jwt"], user_id=config["user_id"])
    
    clear_screen()
    print_header("DECRYPTING LECTURE STREAM DETAILS")
    print(f"Requesting links for Lecture Token: {token}...")
    
    payload = {
        "name": token,
        "course_id": course_id,
        "tile_id": "0",
        "type": "video",
        "device_id": config["device_id"],
        "device_type": "1",  # Android emulator context
        "mobile": config["mobile"]
    }
    
    response = client.call_api("video_file_uploader/get_dist_links", payload)
    if not response.get("status"):
        print(f"\033[91mServer returned error: {response.get('message')}\033[0m")
        input("\nPress Enter...")
        return
        
    data = response.get("data", {})
    meta = data.get("meta", "")
    
    if not meta:
        print("\033[91mNo video metadata returned by server. Checking direct link...\033[0m")
        if data.get("link"):
            print(f"Direct Link: {data.get('link')}")
        input("\nPress Enter...")
        return
        
    print("Decrypting stream URLs...")
    decrypted = decrypt_meta_link(meta, token)
    
    print("\n\033[92m=== PLAYBACK STREAMING LINKS ===\033[0m")
    links = decrypted.get("link", [])
    for link in links:
        print(f"Quality: {link.get('title')}p")
        print(f"M3U8 Play Link: \033[96m{link.get('url')}\033[0m")
        print("-" * 60)
        
    downloads = decrypted.get("download", [])
    if downloads:
        print("\033[92m=== DIRECT DOWNLOAD LINKS ===\033[0m")
        for dl in downloads:
            print(f"Quality: {dl.get('title')}p")
            print(f"MP4 Link: {dl.get('download')}")
            print(f"Key: {dl.get('key')}")
            print("-" * 60)
            
    print("\033[93mIMPORTANT: Set Referer header to: 'https://player.akamai.net.in/' in your player.\033[0m")
    input("\nPress Enter...")

# --- Main CLI Menu ---
def main_menu():
    while True:
        clear_screen()
        config = load_config()
        print_header("SANSKRITI IAS BOT - DASHBOARD")
        print(f"Logged in user: \033[92m{config.get('user_name') or 'NOT LOGGED IN'}\033[0m")
        print(f"Active Mobile : {config.get('mobile')}")
        print(f"Device ID     : {config.get('device_id')}")
        print("-" * 60)
        print(" [1] Set/Update Mobile and Device ID")
        print(" [2] Send Password Reset OTP")
        print(" [3] Reset Password (using OTP)")
        print(" [4] Login with Password")
        print(" [5] View Courses & Classes / PDF Links")
        print(" [0] Exit")
        print("-" * 60)
        
        choice = input("Enter choice: ").strip()
        if choice == "1":
            configure_device()
        elif choice == "2":
            send_reset_otp()
        elif choice == "3":
            verify_otp_and_reset()
        elif choice == "4":
            password_login()
        elif choice == "5":
            list_courses()
        elif choice == "0":
            print("\nExiting Sanskriti IAS Bot. Good bye!")
            break
        else:
            print("\033[91mInvalid choice. Please try again.\033[0m")
            input("\nPress Enter...")

if __name__ == "__main__":
    # Ensure ANSI support on windows terminal
    if os.name == 'nt':
        os.system('color')
    main_menu()
