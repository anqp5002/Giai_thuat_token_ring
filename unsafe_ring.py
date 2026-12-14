"""Mô phỏng TH3 trên một máy để so sánh với Token Ring trong demo.

Hiếu có thể nối lớp này vào dashboard ở chế độ "Tắt Token Ring".
"""

from concurrent.futures import Future
from copy import deepcopy
from threading import Lock, Thread
from time import sleep
from types import SimpleNamespace

from token_ring import ACTIONS, RingNode, _Request, new_request_id


class UnsafeRing:
    """Dùng chung một kho, với các thiết bị ban đầu ở trạng thái AVAILABLE."""

    def __init__(self, node_ids, devices, delay=0.3):
        if delay < 0:
            raise ValueError("delay phải không âm")
        self._nodes = {node_id: SimpleNamespace(node_id=node_id) for node_id in node_ids}
        self._state = {
            device_id: {"status": "AVAILABLE", "borrowed_by": None, "loan_id": None}
            for device_id in devices
        }
        self._writes = []
        self._delay = delay
        self._lock = Lock()

    def submit(self, node_id, device_id, action):
        """Trả Future có request_id và mã kết quả giống RingNode.submit."""
        if node_id not in self._nodes:
            raise ValueError(f"node_id không có trong mô phỏng: {node_id!r}")
        if action not in ACTIONS:
            raise ValueError(f"action phải là BORROW hoặc RETURN, không phải {action!r}")
        request = _Request(new_request_id(), device_id, action)
        future = Future()
        Thread(target=self._run_request, args=(self._nodes[node_id], request, future), daemon=True).start()
        return future

    def snapshot(self):
        """Trả bản sao của state hiện tại và các lần ghi thành công theo thứ tự."""
        with self._lock:
            return deepcopy({"state": self._state, "writes": self._writes})

    def _run_request(self, node, request, future):
        if not future.set_running_or_notify_cancel():
            return
        device_id = request.device_id
        try:
            with self._lock:
                observed = {device_id: dict(self._state[device_id])} if device_id in self._state else {}
            sleep(self._delay)

            # Dùng cùng quy tắc nghiệp vụ trên bản đã đọc trước khi chờ.
            result, loan_id = RingNode._apply(node, observed, request)
            if result == "SUCCESS":
                with self._lock:
                    self._state[device_id] = observed[device_id]
                    self._writes.append({
                        "node_id": node.node_id,
                        "device_id": device_id,
                        "action": request.action,
                        "request_id": request.request_id,
                        "loan_id": loan_id,
                    })
        except Exception as exc:
            future.set_exception(exc)
        else:
            future.set_result({"request_id": request.request_id, "result": result})
