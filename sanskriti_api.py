import base64
import json
import requests
try:
    from Crypto.Cipher import AES
    from Crypto.Util.Padding import pad, unpad
except ImportError:
    # Fallback or alert to install pycryptodome
    raise ImportError("Please run: pip install pycryptodome")

# Derived AES key and IV from the Sanskriti IAS APK
KEY = b"*$!*@(#@$#!@(!@*"
IV = bytes([92, 125, 63, 92, 58, 123, 62, 58, 125, 62, 63, 58, 123, 63, 58, 92])


class SanskritiAPI:
    """
    Sanskriti IAS API Client.
    Handles automatic request encryption and response decryption.
    """
    BASE_URL_APP = "https://app.sanskritiias.in/index.php/data_model/"
    BASE_URL_WEB = "https://www.sanskritiias.com/api/"

    def __init__(self, jwt_token="", user_id="0"):
        self.session = requests.Session()
        self.headers = {
            "Content-Type": "text/plain; charset=utf-8",
            "User-Agent": "Dalvik/2.1.0 (Linux; U; Android 10; Build/QP1A.190711.020)",
            "Host": "app.sanskritiias.in",
            "Connection": "Keep-Alive",
            "userid": user_id,
            "devicetype": "1",
            "jwt": jwt_token,
            "appversion": "38"
        }


    @staticmethod
    def encrypt(data_str: str) -> str:
        """
        Encrypts request body using AES/CBC/PKCS5Padding
        """
        raw_bytes = data_str.encode('utf-8')
        # Pad using PKCS7 (equivalent to PKCS5)
        padded_bytes = pad(raw_bytes, AES.block_size, style='pkcs7')
        
        cipher = AES.new(KEY, AES.MODE_CBC, IV)
        encrypted_bytes = cipher.encrypt(padded_bytes)
        
        return base64.b64encode(encrypted_bytes).decode('utf-8')

    @staticmethod
    def decrypt(encrypted_b64: str) -> dict:
        """
        Decrypts server response using AES/CBC/NoPadding / PKCS5Padding
        """
        ciphertext = base64.b64decode(encrypted_b64)
        cipher = AES.new(KEY, AES.MODE_CBC, IV)
        decrypted_bytes = cipher.decrypt(ciphertext)
        
        # Strip trailing padding bytes / null bytes
        try:
            # Try standard PKCS7 unpadding
            unpadded = unpad(decrypted_bytes, AES.block_size, style='pkcs7')
            json_str = unpadded.decode('utf-8')
        except ValueError:
            # Fallback to general strip for NoPadding
            json_str = decrypted_bytes.decode('utf-8', errors='ignore').strip()
            # Clean control/null bytes
            json_str = "".join([c for c in json_str if ord(c) >= 32 or c in '\n\r\t'])
            
        try:
            return json.loads(json_str)
        except json.JSONDecodeError:
            return {"raw_decrypted_text": json_str}

    def call_api(self, endpoint: str, payload: dict, is_web_api=False) -> dict:
        """
        Sends encrypted POST request to the Sanskriti IAS API and decrypts response.
        """
        base_url = self.BASE_URL_WEB if is_web_api else self.BASE_URL_APP
        url = base_url + endpoint

        # Convert dictionary to JSON string
        json_payload = json.dumps(payload)
        
        # Encrypt the request payload
        encrypted_body = self.encrypt(json_payload)

        # Make the request
        response = self.session.post(url, data=encrypted_body, headers=self.headers)
        
        if response.status_code == 200:
            # Decrypt response text
            return self.decrypt(response.text)
        else:
            return {
                "error": True,
                "status_code": response.status_code,
                "message": f"Server returned error code {response.status_code}",
                "raw_response": response.text
            }


if __name__ == "__main__":
    client = SanskritiAPI()
    print("Checking app version compatibility...")
    version_payload = {"device_id": "android_demo_id", "version": "2.1.4"}
    response = client.call_api("version/version/get_version", version_payload)
    print("Decrypted Response:")
    print(json.dumps(response, indent=2))
