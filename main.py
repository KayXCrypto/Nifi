import requests
import json
import warnings # Để xử lý cảnh báo InsecureRequestWarning
from loguru import logger

# --- Cấu hình ---
NIFI_URL = 'https://vnarmnifip01.wih.wistron:9443/nifi-api'
# Thay thế bằng username và password thực tế của bạn
NIFI_USERNAME = 'V21070066'
NIFI_PASSWORD = 'ABCxyz!123456789'

# ID của Process Group mà bạn muốn kiểm tra (root là 'root')
PROCESS_GROUP_ID = 'root'

# Tên (hoặc một phần tên) của processor PublishMQTT mà bạn muốn giám sát
PUBLISH_MQTT_PROCESSOR_NAME_PART = 'PublishMQTT'

# Ngưỡng cảnh báo (ví dụ)
MAX_QUEUED_FILES_THRESHOLD = 1000 # Số lượng file tối đa trước khi coi là nghẽn
MAX_QUEUED_SIZE_THRESHOLD_BYTES = 10 * 1024 * 1024 # 10MB

# --- Cấu hình bỏ qua cảnh báo SSL không an toàn (KHÔNG KHUYẾN KHÍCH CHO PRODUCTION) ---
# Để môi trường production, hãy thay thế verify=False bằng path đến CA certificate.
# Ví dụ: verify='/path/to/your/nifi_ca.crt'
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

# --- Hàm gọi API NiFi với Bearer token ---
def call_nifi_api(endpoint, method='GET', params=None, data=None):
    """
    Gọi API NiFi với xác thực Bearer token.
    Trả về kết quả JSON hoặc None nếu có lỗi.
    """
    access_token = get_auth_token()
    if not access_token:
        print("Không thể lấy token, dừng cuộc gọi API.")
        return None

    url = f"{NIFI_URL}{endpoint}"
    headers = {
        'Authorization': f'Bearer {access_token}'
    }

    try:
        if method.upper() == 'GET':
            response = requests.get(url, headers=headers, params=params, verify=VERIFY_SSL, timeout=30)
            print(f"kiemtra : {response.text}")
        elif method.upper() == 'POST':
            headers['Content-Type'] = 'application/json' # Thường dùng JSON cho POST body
            response = requests.post(url, headers=headers, params=params, json=data, verify=VERIFY_SSL, timeout=30)
        # Thêm các phương thức khác nếu cần (PUT, DELETE, etc.)
        else:
            print(f"Phương thức HTTP '{method}' chưa được hỗ trợ.")
            return None

        response.raise_for_status() # Ném ngoại lệ cho các mã trạng thái lỗi HTTP

        # Kiểm tra Content-Type trước khi parse JSON
        content_type = response.headers.get('Content-Type', '')
        if 'application/json' in content_type:
            return response.json()
        else:
            # Nếu không phải JSON, trả về text thô hoặc báo lỗi
            print(f"Cảnh báo: Phản hồi không phải JSON (Content-Type: {content_type}).")
            print(f"Phản hồi (text): \n---\n{response.text}\n---")
            return None

    except requests.exceptions.RequestException as e:
        print(f"Lỗi khi gọi API {method} {url}: {e}")
        if response is not None:
            print(f"Status Code: {response.status_code}")
            print(f"Phản hồi (text): \n---\n{response.text}\n---")
        return None
    except json.JSONDecodeError:
        print(f"Lỗi khi parse JSON từ phản hồi API {method} {url}.")
        if response is not None:
            print(f"Phản hồi (text): \n---\n{response.text}\n---")
        return None


# --- Hàm lấy tất cả Processors trong một Process Group ---
def get_processors_in_process_group(pg_id):
    """
    Lấy danh sách tất cả các processor trong một Process Group bằng NiFi API.
    """
    endpoint = f"/process-groups/{pg_id}/processors"
    print(f"Đang gọi API: GET {NIFI_URL}{endpoint}")
    return call_nifi_api(endpoint, method='GET')

# --- Hàm kiểm tra tình trạng nghẽn ---
def check_mqtt_publish_backpressure(processors_data):
    print(f"check : {processors_data}")
    """
    Duyệt qua dữ liệu processor, tìm PublishMQTT và kiểm tra chỉ số hàng đợi.
    Trả về một dictionary chứa trạng thái của các processor PublishMQTT.
    """
    if not processors_data or 'processors' not in processors_data:
        print("Dữ liệu processor không hợp lệ.")
        return []

    mqtt_processors_status = []
    for processor in processors_data['processors']:
        # Kiểm tra xem có thuộc tính 'component' và 'name' không
        if 'component' in processor and 'name' in processor['component']:
            processor_name = processor['component']['name']
            if PUBLISH_MQTT_PROCESSOR_NAME_PART.lower() in processor_name.lower():
                processor_id = processor['id']
                status_snapshot = processor.get('status', {}).get('aggregateSnapshot', {})

                queued_count = status_snapshot.get('queuedCount', 0)
                queued_size = status_snapshot.get('queuedSize', 0)

                is_throttled = False
                throttling_reason = []

                if queued_count > MAX_QUEUED_FILES_THRESHOLD:
                    is_throttled = True
                    throttling_reason.append(f"Số lượng file quá lớn: {queued_count} (max: {MAX_QUEUED_FILES_THRESHOLD})")

                if queued_size > MAX_QUEUED_SIZE_THRESHOLD_BYTES:
                    is_throttled = True
                    throttling_reason.append(f"Dung lượng hàng đợi quá lớn: {queued_size} bytes (max: {MAX_QUEUED_SIZE_THRESHOLD_BYTES} bytes)")

                mqtt_processors_status.append({
                    'id': processor_id,
                    'name': processor_name,
                    'queuedCount': queued_count,
                    'queuedSize': queued_size,
                    'isThrottled': is_throttled,
                    'throttlingReason': throttling_reason
                })
        else:
            print(f"Cảnh báo: Processor thiếu thông tin 'component' hoặc 'name'. Processor: {processor.get('id', 'N/A')}")
    return mqtt_processors_status

# # --- Logic chính ---
# if __name__ == "__main__":
#     print(f"Bắt đầu quá trình kiểm tra áp lực ngược cho PublishMQTT.")

#     processors_data = get_processors_in_process_group(PROCESS_GROUP_ID)
#     print(f"processors_data: {processors_data}")  # In ra dữ liệu nhận được từ API

#     if processors_data is not None:
#         mqtt_status = check_mqtt_publish_backpressure(processors_data)

#         if not mqtt_status:
#             print(f"Không tìm thấy processor nào có tên chứa '{PUBLISH_MQTT_PROCESSOR_NAME_PART}' trong Process Group '{PROCESS_GROUP_ID}'.")
#         else:
#             print("\n--- Kết quả kiểm tra PublishMQTT ---")
#             found_throttled = False
#             for status in mqtt_status:
#                 print(f"Processor: {status['name']} (ID: {status['id']})")
#                 print(f"  Hàng đợi (Số lượng): {status['queuedCount']}")
#                 print(f"  Hàng đợi (Dung lượng): {status['queuedSize']} bytes")
#                 if status['isThrottled']:
#                     print(f"  !!! TÌNH TRẠNG NGHẼN !!! Lý do: {', '.join(status['throttlingReason'])}")
#                     found_throttled = True
#                 else:
#                     print("  -> Tình trạng: OK")
#             print("---------------------------------")

#             if found_throttled:
#                 print("\nCẢNH BÁO: Một hoặc nhiều processor PublishMQTT đang bị nghẽn.")
#             else:
#                 print("\nKhông phát hiện tình trạng nghẽn cho các processor PublishMQTT.")
#     else:
#         print("Không thể lấy thông tin processor. Vui lòng kiểm tra các lỗi trên.")


def test(id):
    token = get_auth_token()
    url = f"{NIFI_URL}/process-groups/{PROCESS_GROUP_ID}/processors"
    get_processgroup_url = f"{NIFI_URL}/process-groups/{id}/processors"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json, text/javascript, */*; q=0.01"
    }
    response = requests.get(get_processgroup_url, headers=headers, verify=False, timeout=10)
    group_data = response.json()
    print(group_data)

def getProcess(group_id):
    token = get_auth_token()
    get_processgroup_url = f"https://vnarmnifip01.wih.wistron:9443/nifi-api/flow/process-groups/{group_id}"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json, text/javascript, */*; q=0.01"
    }
    response = requests.get(get_processgroup_url, headers=headers, verify=False, timeout=10)
    group_data = response.json()
    flow_data = group_data['processGroupFlow']['flow']
    processors = flow_data.get('processors', [])
    sub_process_groups = flow_data.get('processGroups', [])

    # Chỉ xử lý nếu có processors hoặc sub_process_groups
    if processors or sub_process_groups:
        if processors:
            logger.info("Các Processor tìm thấy:")
            for processor in processors:
                processor_name = processor.get('component', {}).get('name', 'Unnamed Processor')
                processor_id = processor.get('id', 'No ID')
                logger.debug(f"  - Processor: {processor_name} (ID: {processor_id})")

        if sub_process_groups:
            logger.info("Các Process Group con tìm thấy:")
            for sub_group in sub_process_groups:
                sub_group_name = sub_group.get('component', {}).get('name', 'Unnamed SubGroup')
                sub_group_id = sub_group.get('id', 'No ID')
                logger.debug(f"  - Sub-Process Group: {sub_group_name} (ID: {sub_group_id})")
def startMqtt(processor_id):
    token = get_auth_token()
    url = f"{NIFI_URL}/processors/{processor_id}/run-status"
    headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json, text/javascript, */*; q=0.01"
        }
    payload = {
    "revision": {
	    "clientId": "value",
	    "version": 5,
	    "lastModifier": "value"
	},
    "state": "STOPPED",
    "disconnectedNodeAcknowledged": True
}
    response = requests.put(url, headers=headers,json=payload, verify=False, timeout=10)
    
    print(response.text)

#getProcess("59e33df3-3733-1cbe-9344-7ac6cda8ea44")
#test("59e33df3-3733-1cbe-9344-7ac6cda8ea44")
startMqtt("59e33df5-3733-1cbe-43a3-01c200a5f3e3")