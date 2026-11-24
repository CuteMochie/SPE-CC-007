# T36 — Đối chiếu mô hình mạng sync và coroutine

Nguyễn Đình Khôi (EX2), 25/11/2026. Phạm vi là workload request/ACK hữu hạn của SPE-CC-007 tại commit `ea791b5c796a18feb3129b526ef5fdf3779061c1`. Căn cứ phân công: tracker nội bộ, sheet TASK TRACKER, T36 dòng 43 (phụ thuộc T27 và T34). Căn cứ phạm vi môn học: project spec, trang PDF 1–2, 8–10 và phản hồi giảng viên ghi nhận ngày 19/11/2026.

## Phương pháp

Mỗi case có N request, đến cách đều a, một application server FCFS, thời gian phục vụ cố định p, hai chặng đi/về mỗi chặng có độ trễ cố định d. Các chặng chỉ thêm delay, không có hàng đợi phục vụ nối tiếp tại link. Không chặn admission theo dung lượng trong workload này. Tất cả lượt được đối chiếu đều chạy đến ACK cuối và không áp dụng warm-up. Các giá trị là đại lượng trên một batch hữu hạn, kể cả khi p/a ≥ 1. T27 M/M giả định phân phối khác và được lưu riêng làm tham chiếu lịch sử.

Với i từ 0 đến N−1, đặt Aᵢ=i·a, Dᵢ=Aᵢ+d, Sᵢ=max(Dᵢ,Cᵢ₋₁), Cᵢ=Sᵢ+p, ACKᵢ=Cᵢ+d, với C₋₁=0. Bốn metric đối chiếu là ACK cuối, mean(ACKᵢ−Aᵢ), mean(Sᵢ−Dᵢ) và N/ACK cuối. Các metric thời gian dùng giây mô phỏng, throughput dùng ACK/giây mô phỏng. Script dùng số thập phân trong recurrence. Sai số tương đối để trống khi expected=0. Check số học dùng rel_tol=1e−9 và abs_tol=1e−10. Đây là ngưỡng kiểm tra sai số floating-point, chưa có tiêu chí chấp nhận thống kê của nhóm. Kiểm tra thêm đủ N request tại từng bước và failed/dropped bằng 0.

## Kết quả đối chiếu

| Nguồn | Sync khớp | Coroutine khớp |
| --- | ---: | ---: |
| Main mới ở ea791b5 | 60/60 | 60/60 |

Bộ mới có 120 lượt, mỗi mode gồm 12 cấu hình × 5 lần. N={50, 100, 250, 500}, a={0.04, 0.02, 0.01} s, p=0.02 s, d=0.001 s và bucket width yêu cầu 0.001 s. Tất cả 480 phép đối chiếu metric của bộ mới đều khớp. Sai số tuyệt đối lớn nhất lần lượt là 1.27e−13 s cho ACK cuối (làm tròn lên), 3.60e−14 s cho mỗi metric latency và queue wait, và 6.26e−13 ACK/s cho throughput.

## Đo overhead trên máy chạy

Thống kê mô tả bằng mean, sample SD, min và max theo từng cấu hình/mode. Seed chỉ là nhãn, do đó các lần chạy lặp ghi nhận biến động overhead trên máy. Chúng không tạo workload ngẫu nhiên độc lập. Các thước đo overhead dùng benchmark wrapper với tracemalloc bật. Peak memory là đỉnh allocation Python được tracemalloc theo dõi. Thứ tự chạy cố định sync rồi coroutine và 5 lượt mỗi cấu hình giới hạn khả năng suy rộng hoặc suy luận nhân quả.

Trong 12 cấu hình mới, tỷ số mean coroutine/sync nằm trong 3.26–3.82 cho wall time, 2.60–6.00 cho CPU time và 1.08–1.32 cho peak traced memory. Ví dụ N=500, a=0.01 s, wall time trung bình ± SD là 0.2033 ± 0.0190 s (sync) và 0.6731 ± 0.0646 s (coroutine). CPU timer trên Windows có bước đo thô, nên tỷ số CPU ở các case nhỏ cần đọc cùng số tuyệt đối và SD.

**Nhận xét validation.** Hai cách điều phối đều tái hiện cùng kết quả mô hình cho workload hữu hạn đã kiểm tra. Với wrapper và môi trường đo này, coroutine tốn thêm thời gian chạy và bộ nhớ theo dõi được. Kết quả chỉ áp dụng cho trình mô phỏng và workload được chạy. Muốn kết luận về lợi ích khi chồng lấp I/O thực cần phép đo riêng trên hệ thống đó.

## Giới hạn và hồ sơ bàn giao

- `max_queue_length` của cả hai scenario được lấy trước khi cộng request vừa đến. Cần DES2/DEV xác nhận định nghĩa trước khi dùng như đỉnh số request chờ sau arrival.
- Case dừng sớm nằm ngoài phép đối chiếu. `failed=N−ACK` có thể gồm request chưa được phát. Queue wait lấy cohort đã đến application, còn latency lấy cohort đã ACK. Bảng hiện tại kiểm tra full drain nên hai cohort đều đủ N.
- Bản ghi bucket width trong CSV là giá trị yêu cầu. Theo code tại commit đo, với horizon mặc định của ma trận, cả hai mode dùng cùng quy tắc tăng width. Các kết quả không bao quát case có horizon cắt ngắn hoặc toàn bộ sáu mô hình trong spec.
- Bộ đính kèm phục vụ EX2 review. Trạng thái tracker cần nhóm cập nhật sau khi xem xét phạm vi, định nghĩa metric và tiêu chí chấp nhận.

[Raw CSV](raw_main.csv) · [Bảng theory vs simulation](theory-vs-simulation.csv) · [Tổng hợp overhead](host-overhead.csv) · [Phạm vi kiểm tra](coverage.csv) · [Provenance và lệnh chạy](provenance.txt) · [Script đối chiếu](t36_compare.py).

## Tái lập bảng từ gốc repo

```powershell
python validation/t36/t36_compare.py validation/t36/raw_main.csv --output-dir validation/t36-rerun
```
