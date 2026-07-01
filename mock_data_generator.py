import os
import csv
import time
import uuid
import random
from datetime import datetime, timedelta
from faker import Faker

# Khởi tạo Faker với ngôn ngữ Tiếng Việt để sinh số điện thoại thực tế
fake = Faker('vi_VN')

# Cấu hình thư mục giả lập FTP Server nhận file CDR
OUTPUT_DIR = "./local_ftp_server"
os.makedirs(OUTPUT_DIR, exist_ok=True)

# Danh sách Tỉnh/Huyện mẫu để sinh danh mục trạm (d_cell)
PROVINCES_DISTRICTS = {
    "Hà Nội": ["Cầu Giấy", "Đống Đa", "Ba Đình", "Hai Bà Trưng", "Nam Từ Liêm"],
    "TP Hồ Chí Minh": ["Quận 1", "Quận 3", "Quận 7", "Bình Thạnh", "Thủ Đức"],
    "Đà Nẵng": ["Hải Châu", "Thanh Khê", "Liên Chiểu", "Sơn Trà"],
    "Hải Phòng": ["Hồng Bàng", "Lê Chân", "Ngô Quyền"]
}

def generate_cell_dimension(num_cells=200):
    """
    Sinh file danh mục trạm cố định (d_cell.csv).
    Spark hoặc DB sẽ lookup dựa trên tập dữ liệu gốc này.
    """
    cell_file = "d_cell.csv"
    cells = []
    cell_ids = []
    
    print(f"[*] Đang khởi tạo danh mục {num_cells} trạm phát sóng phát sóng vào file {cell_file}...")
    
    for i in range(1, num_cells + 1):
        cell_id = f"CELL_{i:04d}"
        cell_ids.append(cell_id)
        province = random.choice(list(PROVINCES_DISTRICTS.keys()))
        district = random.choice(PROVINCES_DISTRICTS[province])
        status = random.choices(["Active", "Inactive", "Maintenance"], weights=[90, 5, 5])[0]
        
        cells.append([
            cell_id, 
            province, 
            district, 
            status, 
            datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        ])
        
    with open(cell_file, mode='w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(["cell_id", "province", "district", "status", "updated_at"])
        writer.writerows(cells)
        
    print("[✓] Khởi tạo danh mục trạm thành công!")
    return cell_ids

def generate_single_cdr(cell_ids):
    """
    Sinh ngẫu nhiên 1 dòng dữ liệu giao dịch CDR theo đúng schema dấu '|'
    """
    cdr_id = str(uuid.uuid4())
    # Sinh số điện thoại ngẫu nhiên sạch
    calling_number = fake.phone_number().replace(" ", "").replace("-", "")
    called_number = fake.phone_number().replace(" ", "").replace("-", "")
    
    # -------------------------------------------------------------
    # EDGE CASE 1: Xử lý dữ liệu đến trễ (Late-arriving data)
    # -------------------------------------------------------------
    now = datetime.now()
    # Cấu hình tỷ lệ 7% tổng số bản ghi bị trễ từ 20 đến 45 phút so với Event Time thực tế
    if random.random() < 0.07:
        delay_minutes = random.randint(20, 45)
        sta_datetime = now - timedelta(minutes=delay_minutes)
    else:
        # Dữ liệu bình thường (độ trễ nhỏ trong khoảng 0-60 giây)
        sta_datetime = now - timedelta(seconds=random.randint(0, 60))
        
    # Cấu hình phân bổ loại cước
    charge_types = ["voice", "data", "sms", "sms_rf", "msc_rf"]
    # Tỷ lệ xuất hiện: Voice(55%), Data(30%), SMS(11%), Hoàn tiền SMS(2%), Hoàn tiền cuộc gọi(2%)
    charge_type = random.choices(charge_types, weights=[55, 30, 11, 2, 2])[0]
    
    # Định dạng thời lượng cuộc gọi (giây) hoặc dung lượng data (KB)
    if charge_type in ["voice", "msc_rf"]:
        call_duration = random.randint(5, 1200) # Cuộc gọi từ 5s - 20 phút
    elif charge_type == "data":
        call_duration = random.randint(100, 51200) # Sử dụng từ 100KB - 50MB
    else:
        call_duration = 0 # SMS không tính duration
        
    # -------------------------------------------------------------
    # EDGE CASE 2: Xử lý giá trị âm cho các loại cước refund (_rf)
    # -------------------------------------------------------------
    if charge_type == "voice":
        call_cost = round(call_duration * 2.5, 2)        # Cước thoại: 2.5 VND/giây
    elif charge_type == "data":
        call_cost = round((call_duration / 1024) * 150, 2) # Cước data: 150 VND/MB
    elif charge_type == "sms":
        call_cost = 300.0                                 # Cước SMS: 300 VND/tin
    elif charge_type == "sms_rf":
        call_cost = -300.0                                # HOÀN TIỀN SMS: Số âm
    elif charge_type == "msc_rf":
        # HOÀN TIỀN THOẠI: Tính toán cước tương ứng thời lượng và ép sang số âm
        call_cost = -round(call_duration * 2.5, 2)

    # Lấy ngẫu nhiên một mã trạm từ danh sách đã gieo (seed) ban đầu
    cell_id = random.choice(cell_ids)
    
    # Trả về chuỗi format phân cách bằng kí tự gạch đứng '|'
    return f"{cdr_id}|{calling_number}|{called_number}|{sta_datetime.strftime('%Y-%m-%d %H:%M:%S')}|{call_duration}|{charge_type}|{call_cost}|{cell_id}"

def start_streaming_simulation(cell_ids, interval_seconds=120, records_per_file=5000):
    """
    Hàm lặp vô hạn mô phỏng tổng đài ghi file cước định kỳ đẩy lên FTP Server.
    """
    print(f"[*] Bắt đầu khởi chạy bộ mô phỏng tổng đài viễn thông thực tế...")
    print(f"[*] Tần suất nhả file: {interval_seconds} giây/lần. Số bản ghi mỗi file: {records_per_file}")
    print(f"[*] Thư mục đích nhận file: {os.path.abspath(OUTPUT_DIR)}")
    print("-" * 70)
    
    file_counter = 1
    try:
        while True:
            current_time_str = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"CDR_TRAFFIC_{current_time_str}.txt"
            filepath = os.path.join(OUTPUT_DIR, filename)
            
            # Sinh danh sách các dòng dữ liệu CDR
            records = [generate_single_cdr(cell_ids) for _ in range(records_per_file)]
            
            # Ghi dữ liệu ra file text tạm thời
            with open(filepath, mode='w', encoding='utf-8') as f:
                f.write("\n".join(records))
                
            print(f"[✓] [{datetime.now().strftime('%H:%M:%S')}] Đã ghi file #{file_counter}: {filename} (~{records_per_file} records)")
            file_counter += 1
            
            # Tạm dừng chờ chu kỳ tiếp theo
            time.sleep(interval_seconds)
            
    except KeyboardInterrupt:
        print("\n[!] Đã dừng script sinh dữ liệu chủ động từ bàn phím.")

if __name__ == "__main__":
    # Bước 1: Sinh dữ liệu danh mục trạm gốc làm Seed dữ liệu trước
    available_cell_ids = generate_cell_dimension(num_cells=150)
    
    # Bước 2: Bật tiến trình sinh file dữ liệu CDR liên tục cứ sau mỗi 2 phút (120 giây)
    # Để test nhanh ở local bạn có thể hạ xuống 10 hoặc 20 giây để file sinh ra liên tục
    start_streaming_simulation(available_cell_ids, interval_seconds=20, records_per_file=3000)