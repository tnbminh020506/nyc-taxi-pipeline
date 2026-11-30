# Cấu hình chung cho pytest.
#
# Các hàm lõi của batch trả DataFrame đã cache. Driver local chỉ có heap mặc định, nên cache dồn
# lại qua nhiều test làm bộ test chậm dần rồi hết bộ nhớ thực thi. Vì vậy mỗi test dùng Spark xong
# đều giải phóng toàn bộ cache.
import pytest


@pytest.fixture(autouse=True)
def clear_spark_cache(request):
    """Sau test có dùng fixture ``spark``: xóa cache. Test không dùng Spark thì không khởi động Spark."""
    if "spark" not in request.fixturenames:
        yield
        return
    spark = request.getfixturevalue("spark")  # Dựng trước, nên được dọn sau fixture này.
    yield
    spark.catalog.clearCache()
