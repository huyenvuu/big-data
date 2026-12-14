"""File operations that work on a local folder and on HDFS (hdfs://...) alike.

Spark reads and writes both through the same calls, but moving and deleting folders
(os.replace, shutil.rmtree) only works locally. For a path with a scheme these helpers use
Hadoop's FileSystem API through the Spark session, so no extra Python package is needed.
"""

import os
import posixpath
import shutil

# ============================================================================================
# Hàm chung để kiểm tra tồn tại / xóa / đổi tên thư mục, chạy được cả local lẫn hdfs://.
# Chứa NOTE khai báo tất cả đường dẫn HDFS của nhóm

# NOTE [THỐNG NHẤT TÊN]: địa chỉ NameNode và các thư mục trên HDFS mà cả nhóm dùng chung.
# Nếu nhóm đổi tên service/namespace trong k8s/hdfs.yaml hoặc đổi cấu trúc thư mục, sửa ở đây
# và trong k8s/batch-layer.sh, k8s/mapreduce.sh, airflow/dags/aero_jobs.py.
#   /history/flights, /history/manifest  master dataset BTS (do k8s/hdfs-load.yaml nạp lần đầu)
#   /raw/aviation/<topic>                dữ liệu thô từ Kafka do batch/archiver.py ghi
#   /master/aviation/dt=YYYY-MM-DD       dữ liệu Kafka đã gộp file theo ngày (batch/compact_raw.py)
#   /views/<tên view>                    batch views do serving/local_serving.py ghi -> Hà (serving) đọc
#   /mr/...                              đầu vào và kết quả MapReduce
#   /checkpoints/archiver/<topic>        checkpoint của archiver
# ============================================================================================
HDFS = "hdfs://namenode-0.namenode.aero.svc.cluster.local:8020"


def is_remote(path):
    """True for hdfs://, s3a://, gs:// and other paths that need Hadoop's FileSystem."""
    return "://" in path and not path.startswith("file://")


def join(base, *parts):
    """os.path.join for local paths; forward slashes for remote ones, also when run on Windows."""
    return posixpath.join(base, *parts) if is_remote(base) else os.path.join(base, *parts)


def _hadoop(spark, path):
    jvm = spark._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    return hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration()), hadoop_path


def exists(spark, path):
    if not is_remote(path):
        return os.path.exists(path)
    fs, p = _hadoop(spark, path)
    return fs.exists(p)


def delete(spark, path):
    if not is_remote(path):
        shutil.rmtree(path, ignore_errors=True)
        return
    fs, p = _hadoop(spark, path)
    fs.delete(p, True)


def makedirs(spark, path):
    if not is_remote(path):
        os.makedirs(path, exist_ok=True)
        return
    fs, p = _hadoop(spark, path)
    fs.mkdirs(p)


def upload(spark, local_path, path):
    """Copy a local file to path, over what is there."""
    fs, p = _hadoop(spark, path)
    fs.copyFromLocalFile(False, True, spark._jvm.org.apache.hadoop.fs.Path(os.path.abspath(local_path)), p)


def replace_dir(spark, staging, final):
    """Put the finished folder `staging` in place of `final`, so readers never see half a folder."""
    if not is_remote(final):
        shutil.rmtree(final, ignore_errors=True)
        os.replace(staging, final)
        return
    fs, final_path = _hadoop(spark, final)
    fs.delete(final_path, True)
    if not fs.rename(spark._jvm.org.apache.hadoop.fs.Path(staging), final_path):
        raise IOError(f"Could not rename {staging} to {final}")


def list_names(spark, path):
    """Names of the entries directly inside a folder; empty if it does not exist."""
    if not is_remote(path):
        return sorted(os.listdir(path)) if os.path.isdir(path) else []
    fs, p = _hadoop(spark, path)
    if not fs.exists(p):
        return []
    return sorted(status.getPath().getName() for status in fs.listStatus(p))
