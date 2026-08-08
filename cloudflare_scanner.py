import socket
import ipaddress
import os
import threading
import queue
import time
import sys

# Synchronized thread controls
counter_lock = threading.Lock()
results_lock = threading.Lock()

scanned_count = 0
open_results = []  # Stores (ip, port, ping_ms) tuples

def get_networks_from_file(filename="ranges.txt"):
    """Read and validate IP ranges directly from ranges.txt file"""
    networks = []
    total_hosts = 0
    
    if not os.path.exists(filename):
        with open(filename, "w") as f:
            pass
        print(f"[!] File '{filename}' was created.")
        print(f"[!] Please add your IP ranges (one per line) inside '{filename}' and run the script again.")
        return None, 0

    with open(filename, "r") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            try:
                network = ipaddress.IPv4Network(line, strict=False)
                networks.append(network)
                if network.prefixlen >= 31:
                    total_hosts += network.num_addresses
                else:
                    total_hosts += (network.num_addresses - 2)
            except ValueError:
                print(f"[-] Invalid IP range format in file: {line}")
                
    if not networks:
        print(f"[!] No valid IP ranges found in '{filename}'.")
        return None, 0
        
    return networks, total_hosts

def get_port():
    """Get target port (Press Enter for default HTTPS port 443)"""
    while True:
        port_input = input("Enter target port (Press Enter for 443): ").strip()
        if not port_input:
            return 443
        try:
            port = int(port_input)
            if 1 <= port <= 65535:
                return port
            else:
                print("[-] Error: Port must be between 1 and 65535.")
        except ValueError:
            print("[-] Error: Please enter numbers only.")

def save_all_sorted_results(filename):
    """Sort open results by ping latency and save final output to file"""
    with results_lock:
        if not open_results:
            print(f"\n[!] No open IPs found.")
            return
            
        print(f"\n[*] Sorting {len(open_results)} open IPs by lowest ping latency...")
        open_results.sort(key=lambda item: item[2])
        
        with open(filename, "w") as f:
            for ip, p, ping in open_results:
                f.write(f"{ip} {p} {ping}ms\n")
                
    print(f"[+] Final sorted results successfully saved to '{filename}'.")

def check_ip(target_ip, port, total_hosts, filename):
    """Check IP availability, measure ping latency, and auto-save in real-time"""
    global scanned_count
    
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(0.5)
    
    is_open = False
    ping_ms = 0.0
    
    start_time = time.perf_counter()
    try:
        result = sock.connect_ex((target_ip, port))
        end_time = time.perf_counter()
        if result == 0:
            is_open = True
            ping_ms = round((end_time - start_time) * 1000, 1)
    except socket.error:
        pass
    finally:
        sock.close()

    with counter_lock:
        scanned_count += 1
        current_scanned = scanned_count
        
        # Batch screen update
        if current_scanned % 20 == 0 or current_scanned == total_hosts or is_open:
            percent = (current_scanned / total_hosts) * 100
            print(f"\r[*] Progress: {percent:.2f}% ({current_scanned}/{total_hosts}) | Scanning: {target_ip:<15}", end="", flush=True)

        if is_open:
            with results_lock:
                open_results.append((target_ip, port, ping_ms))
                # Real-time instant save to file
                with open(filename, "a") as f:
                    f.write(f"{target_ip} {port} {ping_ms}ms\n")
            print(f"\n[+] OPEN: {target_ip} {port} {ping_ms}ms")

def worker_thread(work_queue, port, total_hosts, filename):
    """Worker thread fetching IPs from bounded queue"""
    while True:
        target_ip = work_queue.get()
        if target_ip is None:
            work_queue.task_done()
            break
            
        check_ip(target_ip, port, total_hosts, filename)
        work_queue.task_done()

def scan_network():
    networks_data = get_networks_from_file()
    if networks_data[0] is None:
        return
        
    networks, total_hosts = networks_data
    print(f"[+] Loaded {len(networks)} IP ranges with a total of {total_hosts:,} hosts from ranges.txt.")
    
    port = get_port()
    filename = f"open_ips_port_{port}.txt"
    max_threads = 1000
    
    # Reset/clear previous output file if exists
    if os.path.exists(filename):
        open(filename, "w").close()
    
    # Bounded queue maintains ultra-low RAM footprint (< 15MB)
    work_queue = queue.Queue(maxsize=200)
    
    print(f"\n[*] Starting scanner on port {port} with {max_threads} threads...")
    print(f"[*] Live results are being written to '{filename}'...")
    print("[*] Press Ctrl+C at any time to stop and save current results sorted.\n")
    
    threads = []
    for _ in range(max_threads):
        t = threading.Thread(target=worker_thread, args=(work_queue, port, total_hosts, filename), daemon=True)
        t.start()
        threads.append(t)
        
    try:
        for network in networks:
            for ip in network.hosts():
                work_queue.put(str(ip))
        work_queue.join()
    except KeyboardInterrupt:
        print("\n\n[!] Scan interrupted by user (Ctrl+C).")
    finally:
        # Gracefully stop threads
        for _ in range(max_threads):
            work_queue.put(None)
            
        # Final sort by ping latency and save
        save_all_sorted_results(filename)
        print("[+] Done!")

if __name__ == "__main__":
    scan_network()
