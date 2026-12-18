import requests , time
import json
import warnings # Để xử lý cảnh báo InsecureRequestWarning
from loguru import logger
from sqlalchemy import false

# --- Cấu hình ---
NIFI_URL = 'https://10.20.98.40:9443/nifi-api'
# Thay thế bằng username và password thực tế của bạn
NIFI_USERNAME = 'V21070066'
NIFI_PASSWORD = 'ABCxyz!123456789'

warnings.filterwarnings('ignore', category=requests.packages.urllib3.exceptions.InsecureRequestWarning)
VERIFY_SSL = False # Đặt là True và cung cấp path nếu bạn có CA certificate

# --- Hàm lấy Bearer token ---
def get_auth_token():
    """
    Lấy Bearer token để xác thực API NiFi.
    Trả về token hoặc None nếu có lỗi.
    """
    print("Đang lấy Bearer token từ NiFi...")
    url = f"{NIFI_URL}/access/token"
    headers = {
        "Content-Type": "application/x-www-form-urlencoded"
    }
    payload = {
        "username": NIFI_USERNAME,
        "password": NIFI_PASSWORD
    }
    try:
        response = requests.post(url, headers=headers, data=payload, verify=VERIFY_SSL, timeout=10)

        if response.status_code == 201:
            token = response.text
            print("Lấy Bearer token thành công.")
            return token
        else:
            print(f"Lỗi khi lấy token xác thực (Status Code: {response.status_code}).")
            print(f"Phản hồi (text): \n---\n{response.text}\n---")
            return None
    except requests.exceptions.RequestException as e:
        print(f"Lỗi ngoại lệ khi lấy token xác thực: {e}")
        return None

def empty_data():
    queue_id = "8034f7d3-f560-381a-ea2d-a6a10d7bd159"

    url = f"{NIFI_URL}/flowfile-queues/{queue_id}/drop-requests"

    token = get_auth_token()

    if not token:
        logger.error("Không lấy được Bearer token.")
        return

    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}",
        "Accept": "application/json"
    }

    try:
        drop_req = requests.post(
            url,
            headers=headers,
            verify=VERIFY_SSL,
            timeout=30
        )

        if drop_req.status_code == 202:
            logger.info("Đã gửi yêu cầu xóa Queue thành công.")
            logger.info(f"Response: {drop_req.json()}")


        else:
            logger.error(
                f"Lỗi xóa Queue: HTTP {drop_req.status_code}"
            )
            logger.error(drop_req.text)

    except requests.exceptions.RequestException as e:
        logger.error(f"Lỗi kết nối NiFi: {e}")
while True:
    time.sleep(30)  # Delay 30 giây trước khi thực hiện tiếp
    print("Waiting for 30 seconds before sending the next request...")
    empty_data()