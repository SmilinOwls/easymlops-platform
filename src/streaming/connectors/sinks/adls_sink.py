"""Sink ghi trực tiếp ADLS Gen2 từ PyFlink bằng Workload Identity (DefaultAzureCredential).

Vì sao không dùng FileSink + abfss://: plugin flink-azure-fs-hadoop của Flink 1.17 đóng gói
Hadoop 3.3.x, chưa có WorkloadIdentityTokenProvider. Muốn dùng FileSink phải có account key,
SAS hoặc service principal, trong khi tài khoản lưu trữ đã tắt shared key.

Ngữ nghĩa: AT-LEAST-ONCE. Bản ghi nằm trong ListState (được checkpoint) cho tới khi flush;
sau khi restore, cùng batch được ghi lại với cùng tên file (overwrite). Có thể trùng bản ghi
khi replay giữa 2 checkpoint: DAG khử trùng bằng record_hash.
Không bật checkpoint (profile student) thì batch đang đệm sẽ mất nếu job crash.
"""
import os
import time

from pyflink.common import Types
from pyflink.datastream import DataStream
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ListStateDescriptor, ValueStateDescriptor

from .adls_batching import AdlsBatchWriter, shard_of, to_jsonl_line


class AdlsBufferedWriter(KeyedProcessFunction):
    def __init__(
        self,
        account_url: str,
        container: str,
        flush_records: int,
        flush_seconds: int,
        strip_schema: bool,
    ):
        self.account_url = account_url
        self.container = container
        self.flush_records = flush_records
        self.flush_ms = flush_seconds * 1000
        self.strip_schema = strip_schema

    def open(self, runtime_context):
        # Tạo client trong open(): client Azure không pickle được
        from azure.identity import DefaultAzureCredential
        from azure.storage.filedatalake import DataLakeServiceClient

        service = DataLakeServiceClient(
            self.account_url, credential=DefaultAzureCredential()
        )
        self._writer = AdlsBatchWriter(service.get_file_system_client(self.container))
        self._subtask = runtime_context.get_index_of_this_subtask()
        self._buf = runtime_context.get_list_state(
            ListStateDescriptor("adls_buf", Types.STRING())
        )
        self._first_ts = runtime_context.get_state(
            ValueStateDescriptor("adls_first_ts", Types.LONG())
        )
        self._count = runtime_context.get_state(
            ValueStateDescriptor("adls_count", Types.INT())
        )

    def process_element(self, value, ctx):
        line = to_jsonl_line(value, self.strip_schema)
        if line is not None:
            if self._first_ts.value() is None:
                self._first_ts.update(time.time_ns() // 1000)
                now_ms = ctx.timer_service().current_processing_time()
                ctx.timer_service().register_processing_time_timer(now_ms + self.flush_ms)
            self._buf.add(line)
            count = (self._count.value() or 0) + 1
            self._count.update(count)
            if count >= self.flush_records:
                self._flush(ctx.get_current_key())
        yield from ()

    def on_timer(self, timestamp, ctx):
        self._flush(ctx.get_current_key())
        yield from ()

    def _flush(self, key: int):
        lines = list(self._buf.get())
        first_ts = self._first_ts.value()
        if lines and first_ts is not None:
            self._writer.write(lines, first_ts, self._subtask, key)  # lỗi => job fail + restore
        self._buf.clear()
        self._first_ts.clear()
        self._count.clear()


def attach_adls_sink(stream: DataStream, container: str) -> None:
    """Gắn nhánh ghi ADLS vào stream chuỗi JSON. Bỏ qua nếu ADLS_ACCOUNT_URL không đặt."""
    account_url = os.getenv("ADLS_ACCOUNT_URL", "")
    if not account_url:
        return
    shards = int(os.getenv("ADLS_SHARDS", "16"))
    (
        stream.key_by(lambda v: shard_of(v, shards), key_type=Types.INT())
        .process(
            AdlsBufferedWriter(
                account_url=account_url,
                container=container,
                flush_records=int(os.getenv("ADLS_FLUSH_RECORDS", "20000")),
                flush_seconds=int(os.getenv("ADLS_FLUSH_SECONDS", "60")),
                strip_schema=os.getenv("ADLS_STRIP_SCHEMA", "true").lower() == "true",
            ),
            output_type=Types.STRING(),
        )
        .name(f"adls-sink-{container}")
    )  # toán tử đuôi không phát record nào; DataStream API vẫn thực thi nó
