#!/usr/bin/env python3
"""
Tkinter UI for forwarding RS485 DLT698 frames to a TCP endpoint.

Dependencies:
    pip install pyserial
"""

from __future__ import annotations

import logging
import queue
import socket
import threading
import time
import tkinter as tk
from dataclasses import dataclass
from datetime import datetime
from tkinter import messagebox, scrolledtext, ttk
from typing import Optional

try:
    import serial
    from serial.tools import list_ports
except ImportError:
    serial = None
    list_ports = None


DLT698_START = 0x68
DLT698_END = 0x16


def to_hex(data: bytes) -> str:
    return data.hex(" ").upper()


def parse_user_payload(text: str, mode: str) -> bytes:
    text = text.strip()
    if not text:
        raise ValueError("send data is empty")

    if mode == "ascii":
        return text.encode("utf-8")

    cleaned = text.replace("0x", "").replace("0X", "")
    for sep in (" ", "\r", "\n", "\t", ",", ";", "-"):
        cleaned = cleaned.replace(sep, "")
    if len(cleaned) % 2 != 0:
        raise ValueError("HEX length must be even")
    try:
        return bytes.fromhex(cleaned)
    except ValueError as exc:
        raise ValueError("invalid HEX data") from exc


class Dlt698FrameParser:
    def __init__(self, max_frame_len: int = 4096) -> None:
        self.buf = bytearray()
        self.max_frame_len = max_frame_len

    def feed(self, data: bytes) -> list[bytes]:
        self.buf.extend(data)
        frames: list[bytes] = []

        while True:
            try:
                start = self.buf.index(DLT698_START)
            except ValueError:
                self.buf.clear()
                return frames

            if start > 0:
                del self.buf[:start]

            if len(self.buf) < 4:
                return frames

            payload_len = int.from_bytes(self.buf[1:3], byteorder="little") & 0x3FFF
            total_len = 1 + 2 + payload_len + 1

            if payload_len <= 0 or total_len > self.max_frame_len:
                frames.append(bytes(self.buf[:1]))
                del self.buf[0]
                continue

            if len(self.buf) < total_len:
                return frames

            if self.buf[total_len - 1] != DLT698_END:
                frames.append(bytes(self.buf[:1]))
                del self.buf[0]
                continue

            frames.append(bytes(self.buf[:total_len]))
            del self.buf[:total_len]

    def flush(self) -> bytes:
        data = bytes(self.buf)
        self.buf.clear()
        return data


@dataclass
class ForwardConfig:
    serial_port: str
    baud: int
    bytesize: int
    parity: str
    stopbits: float
    tcp_host: str
    tcp_port: int
    raw_mode: bool
    tcp_to_serial: bool
    capture_tcp: bool
    frame_timeout: float = 0.2
    read_size: int = 512
    tcp_timeout: float = 0.2
    reconnect_delay: float = 2.0


@dataclass
class SendCommand:
    target: str
    data: bytes


class ForwardWorker(threading.Thread):
    def __init__(
        self,
        config: ForwardConfig,
        events: queue.Queue[tuple[str, str]],
        commands: queue.Queue[SendCommand],
    ) -> None:
        super().__init__(daemon=True)
        self.config = config
        self.events = events
        self.commands = commands
        self.stop_event = threading.Event()
        self.option_lock = threading.Lock()
        self.tcp_to_serial = config.tcp_to_serial
        self.capture_tcp = config.capture_tcp
        self.sock: Optional[socket.socket] = None
        self.ser = None

    def set_tcp_options(self, tcp_to_serial: bool, capture_tcp: bool) -> None:
        with self.option_lock:
            self.tcp_to_serial = tcp_to_serial
            self.capture_tcp = capture_tcp

    def _get_tcp_options(self) -> tuple[bool, bool]:
        with self.option_lock:
            return self.tcp_to_serial, self.capture_tcp

    def stop(self) -> None:
        self.stop_event.set()
        self._close_tcp()
        if self.ser is not None:
            try:
                self.ser.close()
            except Exception:
                pass

    def run(self) -> None:
        if serial is None:
            self._emit("ERROR", "pyserial is not installed. Run: pip install pyserial")
            return

        try:
            self.ser = serial.Serial(
                port=self.config.serial_port,
                baudrate=self.config.baud,
                bytesize=self.config.bytesize,
                parity=self.config.parity,
                stopbits=self.config.stopbits,
                timeout=0.05,
            )
        except Exception as exc:
            self._emit("ERROR", f"open serial failed: {exc}")
            return

        self._emit("INFO", f"serial open: {self.config.serial_port} {self.config.baud}")
        parser = Dlt698FrameParser()
        last_rx = time.monotonic()

        try:
            while not self.stop_event.is_set():
                self._handle_commands()

                data = self.ser.read(self.config.read_size)
                now = time.monotonic()

                if data:
                    last_rx = now
                    if self.config.raw_mode:
                        self._send_tcp(data, "SERIAL RX")
                    else:
                        for frame in parser.feed(data):
                            self._send_tcp(frame, "DLT698 RX")
                elif not self.config.raw_mode and now - last_rx >= self.config.frame_timeout:
                    stale = parser.flush()
                    if stale:
                        self._send_tcp(stale, "TIMEOUT RX")

                tcp_to_serial, capture_tcp = self._get_tcp_options()
                if tcp_to_serial or capture_tcp:
                    reply = self._recv_tcp()
                    if reply:
                        self._emit("TCP RX", f"{len(reply)} bytes  {to_hex(reply)}")
                        if tcp_to_serial:
                            try:
                                self.ser.write(reply)
                                self.ser.flush()
                                self._emit("SERIAL TX", f"{len(reply)} bytes from TCP  {to_hex(reply)}")
                            except Exception as exc:
                                self._emit("ERROR", f"serial write failed for TCP RX: {exc}")
                        else:
                            self._emit("INFO", "TCP RX captured only; TCP to serial is off")
        finally:
            self._close_tcp()
            try:
                self.ser.close()
            except Exception:
                pass
            self._emit("INFO", "forward stopped")

    def _handle_commands(self) -> None:
        while True:
            try:
                command = self.commands.get_nowait()
            except queue.Empty:
                return

            if command.target == "tcp":
                self._send_tcp(command.data, "MANUAL TCP")
            elif command.target == "serial":
                if self.ser is None:
                    self._emit("ERROR", "serial is not open")
                    continue
                try:
                    self.ser.write(command.data)
                    self.ser.flush()
                    self._emit("MANUAL SERIAL", f"{len(command.data)} bytes  {to_hex(command.data)}")
                except Exception as exc:
                    self._emit("ERROR", f"manual serial send failed: {exc}")

    def _connect_tcp(self) -> Optional[socket.socket]:
        while not self.stop_event.is_set() and self.sock is None:
            try:
                sock = socket.create_connection(
                    (self.config.tcp_host, self.config.tcp_port),
                    timeout=self.config.tcp_timeout,
                )
                sock.settimeout(self.config.tcp_timeout)
                self.sock = sock
                self._emit("INFO", f"tcp connected: {self.config.tcp_host}:{self.config.tcp_port}")
            except OSError as exc:
                self._emit("WARN", f"tcp connect failed: {exc}; retry in {self.config.reconnect_delay:.1f}s")
                self.stop_event.wait(self.config.reconnect_delay)
        return self.sock

    def _close_tcp(self) -> None:
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
            self.sock = None

    def _send_tcp(self, data: bytes, title: str) -> None:
        self._emit(title, f"{len(data)} bytes  {to_hex(data)}")
        while not self.stop_event.is_set():
            sock = self._connect_tcp()
            if sock is None:
                return
            try:
                sock.sendall(data)
                self._emit("TCP TX", f"{len(data)} bytes sent")
                return
            except OSError as exc:
                self._emit("WARN", f"tcp send failed: {exc}; reconnecting")
                self._close_tcp()
                self.stop_event.wait(self.config.reconnect_delay)

    def _recv_tcp(self) -> bytes:
        sock = self._connect_tcp()
        if sock is None:
            return b""
        try:
            return sock.recv(4096)
        except socket.timeout:
            return b""
        except OSError as exc:
            self._emit("WARN", f"tcp recv failed: {exc}")
            self._close_tcp()
            return b""

    def _emit(self, level: str, message: str) -> None:
        self.events.put((level, message))


class App(tk.Tk):
    def __init__(self) -> None:
        super().__init__()
        self.title("RS485 DLT698 to TCP")
        self.geometry("1080x760")
        self.minsize(940, 620)

        self.events: queue.Queue[tuple[str, str]] = queue.Queue()
        self.commands: queue.Queue[SendCommand] = queue.Queue()
        self.worker: Optional[ForwardWorker] = None

        self.serial_port = tk.StringVar()
        self.baud = tk.StringVar(value="9600")
        self.bytesize = tk.StringVar(value="8")
        self.parity = tk.StringVar(value="N")
        self.stopbits = tk.StringVar(value="1")
        self.tcp_host = tk.StringVar(value="192.168.1.100")
        self.tcp_port = tk.StringVar(value="2404")
        self.raw_mode = tk.BooleanVar(value=False)
        self.tcp_to_serial = tk.BooleanVar(value=True)
        self.capture_tcp = tk.BooleanVar(value=True)
        self.send_mode = tk.StringVar(value="hex")
        self.status = tk.StringVar(value="stopped")

        self._build_ui()
        self._refresh_ports()
        self.after(100, self._drain_events)
        self.protocol("WM_DELETE_WINDOW", self._on_close)

    def _build_ui(self) -> None:
        self.columnconfigure(0, weight=1)
        self.rowconfigure(1, weight=1)

        top = ttk.LabelFrame(self, text="Connection", padding=10)
        top.grid(row=0, column=0, sticky="ew", padx=10, pady=10)
        top.columnconfigure(1, weight=1)
        top.columnconfigure(6, weight=1)

        ttk.Label(top, text="Serial").grid(row=0, column=0, sticky="w")
        self.port_combo = ttk.Combobox(top, textvariable=self.serial_port, width=18)
        self.port_combo.grid(row=0, column=1, sticky="ew", padx=(6, 8))
        ttk.Button(top, text="Refresh", command=self._refresh_ports).grid(row=0, column=2, padx=(0, 14))

        ttk.Label(top, text="Baud").grid(row=0, column=3, sticky="w")
        ttk.Combobox(
            top,
            textvariable=self.baud,
            width=10,
            values=("1200", "2400", "4800", "9600", "19200", "38400", "57600", "115200"),
        ).grid(row=0, column=4, sticky="w", padx=(6, 14))

        ttk.Label(top, text="TCP host").grid(row=0, column=5, sticky="e")
        ttk.Entry(top, textvariable=self.tcp_host, width=18).grid(row=0, column=6, sticky="ew", padx=(6, 8))

        ttk.Label(top, text="Port").grid(row=0, column=7, sticky="w")
        ttk.Entry(top, textvariable=self.tcp_port, width=8).grid(row=0, column=8, sticky="w", padx=(6, 0))

        ttk.Label(top, text="Data bits").grid(row=1, column=0, sticky="w", pady=(10, 0))
        ttk.Combobox(top, textvariable=self.bytesize, width=8, values=("8", "7", "6", "5")).grid(
            row=1, column=1, sticky="w", padx=(6, 8), pady=(10, 0)
        )

        ttk.Label(top, text="Parity").grid(row=1, column=3, sticky="w", pady=(10, 0))
        ttk.Combobox(top, textvariable=self.parity, width=8, values=("N", "E", "O")).grid(
            row=1, column=4, sticky="w", padx=(6, 14), pady=(10, 0)
        )

        ttk.Label(top, text="Stop bits").grid(row=1, column=5, sticky="e", pady=(10, 0))
        ttk.Combobox(top, textvariable=self.stopbits, width=8, values=("1", "1.5", "2")).grid(
            row=1, column=6, sticky="w", padx=(6, 8), pady=(10, 0)
        )

        ttk.Checkbutton(top, text="Raw forward", variable=self.raw_mode).grid(
            row=1, column=7, sticky="w", pady=(10, 0)
        )
        ttk.Checkbutton(
            top,
            text="TCP to serial",
            variable=self.tcp_to_serial,
            command=self._sync_runtime_options,
        ).grid(
            row=1, column=8, sticky="w", pady=(10, 0)
        )
        ttk.Checkbutton(
            top,
            text="Capture TCP RX",
            variable=self.capture_tcp,
            command=self._sync_runtime_options,
        ).grid(
            row=2, column=7, columnspan=2, sticky="w", pady=(10, 0)
        )

        middle = ttk.Frame(self, padding=(10, 0, 10, 10))
        middle.grid(row=1, column=0, sticky="nsew")
        middle.columnconfigure(0, weight=1)
        middle.rowconfigure(1, weight=1)

        toolbar = ttk.Frame(middle)
        toolbar.grid(row=0, column=0, sticky="ew", pady=(0, 8))
        self.start_button = ttk.Button(toolbar, text="Start", command=self._start)
        self.start_button.pack(side=tk.LEFT)
        self.stop_button = ttk.Button(toolbar, text="Stop", command=self._stop, state=tk.DISABLED)
        self.stop_button.pack(side=tk.LEFT, padx=(8, 0))
        ttk.Button(toolbar, text="Clear", command=self._clear_log).pack(side=tk.LEFT, padx=(8, 0))
        ttk.Label(toolbar, textvariable=self.status).pack(side=tk.RIGHT)

        self.log = scrolledtext.ScrolledText(middle, wrap=tk.WORD, font=("Consolas", 10))
        self.log.grid(row=1, column=0, sticky="nsew")
        self.log.tag_configure("ERROR", foreground="#B00020")
        self.log.tag_configure("WARN", foreground="#9A5B00")
        self.log.tag_configure("INFO", foreground="#005A9E")
        self.log.tag_configure("RX", foreground="#006B3C")
        self.log.tag_configure("TX", foreground="#6A3D9A")

        send_box = ttk.LabelFrame(self, text="Manual send", padding=10)
        send_box.grid(row=2, column=0, sticky="ew", padx=10, pady=(0, 10))
        send_box.columnconfigure(1, weight=1)

        ttk.Label(send_box, text="Data").grid(row=0, column=0, sticky="w")
        self.send_text = ttk.Entry(send_box)
        self.send_text.grid(row=0, column=1, sticky="ew", padx=(6, 10))
        ttk.Radiobutton(send_box, text="HEX", variable=self.send_mode, value="hex").grid(row=0, column=2)
        ttk.Radiobutton(send_box, text="ASCII", variable=self.send_mode, value="ascii").grid(row=0, column=3)
        ttk.Button(send_box, text="Send TCP", command=lambda: self._manual_send("tcp")).grid(
            row=0, column=4, padx=(10, 0)
        )
        ttk.Button(send_box, text="Send Serial", command=lambda: self._manual_send("serial")).grid(
            row=0, column=5, padx=(8, 0)
        )

    def _refresh_ports(self) -> None:
        ports = []
        if list_ports is not None:
            ports = [port.device for port in list_ports.comports()]
        self.port_combo["values"] = ports
        if ports and not self.serial_port.get():
            self.serial_port.set(ports[0])

    def _start(self) -> None:
        try:
            config = ForwardConfig(
                serial_port=self.serial_port.get().strip(),
                baud=int(self.baud.get()),
                bytesize=int(self.bytesize.get()),
                parity=self.parity.get(),
                stopbits=float(self.stopbits.get()),
                tcp_host=self.tcp_host.get().strip(),
                tcp_port=int(self.tcp_port.get()),
                raw_mode=self.raw_mode.get(),
                tcp_to_serial=self.tcp_to_serial.get(),
                capture_tcp=self.capture_tcp.get(),
            )
        except ValueError as exc:
            messagebox.showerror("Invalid parameters", f"parameter format error: {exc}")
            return

        if not config.serial_port:
            messagebox.showerror("Invalid parameters", "select or enter a serial port")
            return
        if not config.tcp_host:
            messagebox.showerror("Invalid parameters", "enter TCP host")
            return

        self.worker = ForwardWorker(config, self.events, self.commands)
        self.worker.start()
        self._sync_runtime_options()
        self.status.set("running")
        self.start_button.configure(state=tk.DISABLED)
        self.stop_button.configure(state=tk.NORMAL)

    def _stop(self) -> None:
        if self.worker is not None:
            self.worker.stop()
            self.worker = None
        self.status.set("stopped")
        self.start_button.configure(state=tk.NORMAL)
        self.stop_button.configure(state=tk.DISABLED)

    def _manual_send(self, target: str) -> None:
        try:
            data = parse_user_payload(self.send_text.get(), self.send_mode.get())
        except ValueError as exc:
            messagebox.showerror("Invalid send data", str(exc))
            return

        if self.worker is None:
            threading.Thread(target=self._manual_send_once, args=(target, data), daemon=True).start()
            return

        self.commands.put(SendCommand(target=target, data=data))

    def _sync_runtime_options(self) -> None:
        if self.worker is not None:
            self.worker.set_tcp_options(
                tcp_to_serial=self.tcp_to_serial.get(),
                capture_tcp=self.capture_tcp.get(),
            )
            self.events.put(
                (
                    "INFO",
                    f"runtime options: tcp_to_serial={self.tcp_to_serial.get()}, "
                    f"capture_tcp={self.capture_tcp.get()}",
                )
            )

    def _manual_send_once(self, target: str, data: bytes) -> None:
        if target == "tcp":
            host = self.tcp_host.get().strip()
            try:
                port = int(self.tcp_port.get())
            except ValueError:
                self.events.put(("ERROR", "invalid TCP port"))
                return
            if not host:
                self.events.put(("ERROR", "enter TCP host"))
                return
            try:
                with socket.create_connection((host, port), timeout=2.0) as sock:
                    sock.sendall(data)
                self.events.put(("MANUAL TCP", f"{len(data)} bytes  {to_hex(data)}"))
                self.events.put(("TCP TX", f"{len(data)} bytes sent by one-shot connection"))
            except OSError as exc:
                self.events.put(("ERROR", f"manual TCP send failed: {exc}"))
            return

        if serial is None:
            self.events.put(("ERROR", "pyserial is not installed. Run: pip install pyserial"))
            return
        try:
            with serial.Serial(
                port=self.serial_port.get().strip(),
                baudrate=int(self.baud.get()),
                bytesize=int(self.bytesize.get()),
                parity=self.parity.get(),
                stopbits=float(self.stopbits.get()),
                timeout=0.2,
            ) as ser:
                ser.write(data)
                ser.flush()
            self.events.put(("MANUAL SERIAL", f"{len(data)} bytes  {to_hex(data)}"))
        except Exception as exc:
            self.events.put(("ERROR", f"manual serial send failed: {exc}"))

    def _clear_log(self) -> None:
        self.log.delete("1.0", tk.END)

    def _drain_events(self) -> None:
        while True:
            try:
                level, message = self.events.get_nowait()
            except queue.Empty:
                break
            self._append_log(level, message)
        self.after(100, self._drain_events)

    def _append_log(self, level: str, message: str) -> None:
        ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
        tag = "INFO"
        if "RX" in level:
            tag = "RX"
        elif "TX" in level or "MANUAL" in level:
            tag = "TX"
        elif level in ("ERROR", "WARN", "INFO"):
            tag = level
        self.log.insert(tk.END, f"[{ts}] {level:<14} {message}\n", tag)
        self.log.see(tk.END)

    def _on_close(self) -> None:
        self._stop()
        self.destroy()


def main() -> int:
    logging.basicConfig(level=logging.INFO)
    app = App()
    app.mainloop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
