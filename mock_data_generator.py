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


PROVINCES_WARDS = {
    # ── MIỀN BẮC ──────────────────────────────────────────────
    "Hà Nội": [
        "Hoàn Kiếm", "Ba Đình", "Đống Đa", "Hai Bà Trưng",
        "Cầu Giấy", "Thanh Xuân", "Hoàng Mai", "Long Biên",
        "Nam Từ Liêm", "Bắc Từ Liêm", "Tây Hồ", "Hà Đông",
        "Sóc Sơn", "Đông Anh", "Gia Lâm", "Thường Tín",
        "Thanh Oai", "Chương Mỹ", "Mỹ Đức", "Ba Vì"
    ],
    # Tuyên Quang (hợp nhất Hà Giang + Tuyên Quang)
    "Tuyên Quang": [
        "Tuyên Quang", "Hà Giang", "Bắc Mê", "Đồng Văn",
        "Mèo Vạc", "Yên Minh", "Chiêm Hóa", "Nà Hang", "Lâm Bình"
    ],
    # Lào Cai (hợp nhất Yên Bái + Lào Cai)
    "Lào Cai": [
        "Lào Cai", "Yên Bái", "Sa Pa", "Bắc Hà",
        "Mù Cang Chải", "Nghĩa Lộ", "Văn Chấn", "Trấn Yên"
    ],
    # Thái Nguyên (hợp nhất Bắc Kạn + Thái Nguyên)
    "Thái Nguyên": [
        "Thái Nguyên", "Bắc Kạn", "Sông Công", "Phổ Yên",
        "Bắc Sơn", "Chợ Đồn", "Na Rì", "Chợ Mới"
    ],
    # Phú Thọ (hợp nhất Vĩnh Phúc + Hòa Bình + Phú Thọ)
    "Phú Thọ": [
        "Việt Trì", "Vĩnh Yên", "Hòa Bình", "Phúc Yên",
        "Lâm Thao", "Thanh Sơn", "Lương Sơn", "Kim Bôi",
        "Tam Đảo", "Xuân Hòa"
    ],
    # Bắc Ninh (hợp nhất Bắc Giang + Bắc Ninh)
    "Bắc Ninh": [
        "Bắc Ninh", "Bắc Giang", "Từ Sơn", "Tiên Du",
        "Lạng Giang", "Lục Nam", "Sơn Động", "Yên Thế"
    ],
    # Hưng Yên (hợp nhất Thái Bình + Hưng Yên)
    "Hưng Yên": [
        "Hưng Yên", "Thái Bình", "Mỹ Hào", "Khoái Châu",
        "Quỳnh Phụ", "Đông Hưng", "Kiến Xương", "Vũ Thư"
    ],
    # Hải Phòng (hợp nhất Hải Dương + Hải Phòng)
    "Hải Phòng": [
        "Hồng Bàng", "Ngô Quyền", "Lê Chân", "Kiến An",
        "Hải An", "Đồ Sơn", "Dương Kinh", "Hải Dương",
        "Chí Linh", "Kinh Môn", "Nam Sách"
    ],
    # Ninh Bình (hợp nhất Hà Nam + Nam Định + Ninh Bình)
    "Ninh Bình": [
        "Ninh Bình", "Nam Định", "Phủ Lý", "Hoa Lư",
        "Bình Lục", "Ý Yên", "Trực Ninh", "Xuân Trường"
    ],
    # Giữ nguyên - Miền Bắc
    "Cao Bằng": [
        "Cao Bằng", "Trùng Khánh", "Hạ Lang", "Bảo Lâm", "Nguyên Bình"
    ],
    "Lạng Sơn": [
        "Lạng Sơn", "Đồng Đăng", "Lộc Bình", "Cao Lộc", "Bắc Sơn"
    ],
    "Quảng Ninh": [
        "Hạ Long", "Cẩm Phả", "Uông Bí", "Móng Cái",
        "Vân Đồn", "Tiên Yên", "Ba Chẽ", "Cô Tô"
    ],
    "Thanh Hóa": [
        "Thanh Hóa", "Sầm Sơn", "Bỉm Sơn", "Ngọc Lặc",
        "Như Xuân", "Quan Sơn", "Mường Lát", "Hậu Lộc"
    ],
    "Lai Châu": [
        "Lai Châu", "Tam Đường", "Phong Thổ", "Sìn Hồ", "Mường Tè"
    ],
    "Điện Biên": [
        "Điện Biên Phủ", "Mường Lay", "Tủa Chùa", "Điện Biên Đông", "Mường Nhé"
    ],
    "Sơn La": [
        "Sơn La", "Mộc Châu", "Thuận Châu", "Phù Yên", "Quỳnh Nhai"
    ],
    # ── MIỀN TRUNG ────────────────────────────────────────────
    "Nghệ An": [
        "Vinh", "Cửa Lò", "Thái Hòa", "Con Cuông",
        "Quỳ Hợp", "Nghĩa Đàn", "Quỳnh Lưu", "Diễn Châu"
    ],
    "Hà Tĩnh": [
        "Hà Tĩnh", "Hồng Lĩnh", "Kỳ Anh", "Vũ Quang", "Hương Sơn"
    ],
    # Huế (giữ nguyên, đã là thành phố trực thuộc TW từ 2024)
    "Huế": [
        "Phú Xuân", "Tây Lộc", "Thuận Hóa", "Phú Hội",
        "Phong Điền", "A Lưới", "Nam Đông", "Phú Vang"
    ],
    # Quảng Trị (hợp nhất Quảng Bình + Quảng Trị)
    "Quảng Trị": [
        "Đông Hà", "Quảng Trị", "Đồng Hới", "Ba Đồn",
        "Vĩnh Linh", "Gio Linh", "Bố Trạch", "Lệ Thủy"
    ],
    # Đà Nẵng (hợp nhất Quảng Nam + Đà Nẵng)
    "Đà Nẵng": [
        "Hải Châu", "Thanh Khê", "Sơn Trà", "Ngũ Hành Sơn",
        "Liên Chiểu", "Cẩm Lệ", "Tam Kỳ", "Hội An",
        "Điện Bàn", "Núi Thành", "Duy Xuyên"
    ],
    # Quảng Ngãi (hợp nhất Kon Tum + Quảng Ngãi)
    "Quảng Ngãi": [
        "Quảng Ngãi", "Kon Tum", "Đức Phổ", "Mộ Đức",
        "Đăk Tô", "Ngọc Hồi", "Sa Thầy"
    ],
    # Gia Lai (hợp nhất Bình Định + Gia Lai)
    "Gia Lai": [
        "Pleiku", "Quy Nhơn", "An Khê", "Ayun Pa",
        "Tây Sơn", "Hoài Nhơn", "An Lão", "Ia Grai"
    ],
    # Đắk Lắk (hợp nhất Phú Yên + Đắk Lắk)
    "Đắk Lắk": [
        "Buôn Ma Thuột", "Tuy Hòa", "Buôn Hồ", "Sông Hinh",
        "Đồng Xuân", "Ea H'leo", "Krông Búk", "Lắk"
    ],
    # Khánh Hòa (hợp nhất Ninh Thuận + Khánh Hòa)
    "Khánh Hòa": [
        "Nha Trang", "Cam Ranh", "Phan Rang-Tháp Chàm",
        "Ninh Hải", "Thuận Bắc", "Diên Khánh", "Khánh Vĩnh"
    ],
    # Lâm Đồng (hợp nhất Đắk Nông + Bình Thuận + Lâm Đồng)
    "Lâm Đồng": [
        "Đà Lạt", "Phan Thiết", "Gia Nghĩa", "Bảo Lộc",
        "La Gi", "Đức Trọng", "Đắk R'Lấp", "Hàm Thuận Nam"
    ],
    # ── MIỀN NAM ──────────────────────────────────────────────
    # TP HCM (hợp nhất Bà Rịa-Vũng Tàu + Bình Dương + TP HCM)
    "TP Hồ Chí Minh": [
        "Quận 1", "Quận 3", "Quận 4", "Quận 5", "Quận 6",
        "Quận 7", "Quận 8", "Quận 10", "Quận 11", "Quận 12",
        "Bình Thạnh", "Gò Vấp", "Phú Nhuận", "Tân Bình",
        "Tân Phú", "Bình Tân", "Thủ Đức", "Vũng Tàu",
        "Bà Rịa", "Thủ Dầu Một", "Dĩ An", "Thuận An"
    ],
    # Đồng Nai (hợp nhất Bình Phước + Đồng Nai)
    "Đồng Nai": [
        "Biên Hòa", "Long Khánh", "Đồng Xoài", "Phước Long",
        "Trảng Bom", "Nhơn Trạch", "Chơn Thành", "Bù Đốp"
    ],
    # Tây Ninh (hợp nhất Long An + Tây Ninh)
    "Tây Ninh": [
        "Tây Ninh", "Tân An", "Hòa Thành", "Trảng Bàng",
        "Đức Huệ", "Mộc Hóa", "Tân Thạnh", "Kiến Tường"
    ],
    # Cần Thơ (hợp nhất Sóc Trăng + Hậu Giang + Cần Thơ)
    "Cần Thơ": [
        "Ninh Kiều", "Bình Thủy", "Cái Răng", "Ô Môn",
        "Vị Thanh", "Sóc Trăng", "Ngã Bảy", "Long Mỹ"
    ],
    # Vĩnh Long (hợp nhất Bến Tre + Trà Vinh + Vĩnh Long)
    "Vĩnh Long": [
        "Vĩnh Long", "Bến Tre", "Trà Vinh", "Bình Minh",
        "Châu Thành", "Mỏ Cày Nam", "Tiểu Cần", "Cầu Kè"
    ],
    # Đồng Tháp (hợp nhất Tiền Giang + Đồng Tháp)
    "Đồng Tháp": [
        "Cao Lãnh", "Sa Đéc", "Mỹ Tho", "Gò Công",
        "Hồng Ngự", "Tháp Mười", "Lai Vung", "Cai Lậy"
    ],
    # An Giang (hợp nhất Kiên Giang + An Giang)
    "An Giang": [
        "Long Xuyên", "Châu Đốc", "Rạch Giá", "Hà Tiên",
        "Phú Quốc", "Tân Châu", "Châu Phú", "Kiên Lương"
    ],
    # Cà Mau (hợp nhất Bạc Liêu + Cà Mau)
    "Cà Mau": [
        "Cà Mau", "Bạc Liêu", "Năm Căn", "Sông Đốc",
        "Hòa Bình", "Đầm Dơi", "Giá Rai"
    ],
}

def generate_cell_dimension(num_cells=200):
    
    cell_file = "d_cell.csv"
    cells = []
    cell_ids = []

    print(f"[*] Đang khởi tạo danh mục {num_cells} trạm phát sóng vào file {cell_file}...")

    for i in range(1, num_cells + 1):
        cell_id = f"CELL_{i:04d}"
        cell_ids.append(cell_id)
        province = random.choice(list(PROVINCES_WARDS.keys()))
        ward = random.choice(PROVINCES_WARDS[province])
        status = random.choices(["Active", "Inactive", "Maintenance"], weights=[90, 5, 5])[0]

        cells.append([
            cell_id,
            province,
            ward,
            status,
            datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        ])

    with open(cell_file, mode='w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        # Đổi tên cột district -> ward_commune (xã/phường theo hành chính mới)
        writer.writerow(["cell_id", "province", "ward_commune", "status", "updated_at"])
        writer.writerows(cells)

    print(f"[✓] Khởi tạo danh mục trạm thành công! ({len(PROVINCES_WARDS)} tỉnh/thành phủ sóng)")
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
    # EDGE CASE 1: Xu ly du lieu den tre (Late-arriving data)
    # -------------------------------------------------------------
    # Phan bo 3 nhom tuong ung 3 luong xu ly trong Silver layer:
    #
    #   Nhom A (~87%) - On-time  : delay 0-60s       -> silver_cdr
    #   Nhom B (~10%) - Late/SLA : delay 3-9 phut    -> silver_cdr_late
    #   Nhom C ( ~3%) - Qua SLA  : delay 11-45 phut  -> quarantine_cdr (late_beyond_sla)
    #
    # Nguong phan loai phai khop voi silver_cdr.py:
    #   WATERMARK_SECONDS  = 300   (5 phut)
    #   LATE_SLA_SECONDS   = 600   (10 phut)
    now = datetime.now()
    r = random.random()
    if r < 0.87:
        # Nhom A: On-time - delay 0-240 giay (duoi 5 phut)
        sta_datetime = now - timedelta(seconds=random.randint(0, 240))
    elif r < 0.97:
        # Nhom B: Late nhung trong SLA - delay 6-9 phut
        # bat dau tu 6 phut de chac chan vuot nguong watermark 5 phut
        delay_minutes = random.randint(6, 9)
        sta_datetime = now - timedelta(minutes=delay_minutes)
    else:
        # Nhom C: Qua SLA (> 10 phut) -> se vao quarantine voi ly do late_beyond_sla
        delay_minutes = random.randint(11, 45)
        sta_datetime = now - timedelta(minutes=delay_minutes)
        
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
    start_streaming_simulation(available_cell_ids, interval_seconds=10, records_per_file=3000)