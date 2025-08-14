#!/usr/bin/env python3
"""
Revised Master Node for Distributed Email Web Scraper
- Improved connection handling and worker management
- Better email merging logic
- Enhanced logging and error handling
- More robust networking
"""

import sys
import os
import time
import queue
import threading
import socket
import pickle
import csv
from datetime import datetime
from urllib.parse import urlparse
import argparse
import logging
from collections import defaultdict

# ------------ Logging ------------
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger("master")

class MasterNode:
    def __init__(self, base_url, scraping_time_minutes, num_nodes):
        self.base_url = base_url
        self.scraping_time = int(scraping_time_minutes) * 60  # Convert to seconds
        self.num_nodes = int(num_nodes)

        self.url_queue = queue.Queue()
        self.visited_urls = set()

        # email -> merged info dict
        self.scraped_emails = {}

        self.pages_scraped = 0
        self.total_emails_found = 0

        # Locks for thread safety
        self.visited_lock = threading.Lock()
        self.email_lock = threading.Lock()
        self.pages_lock = threading.Lock()

        self.workers = []
        self.worker_threads = []

        self.start_time = None
        self.end_time = None
        self.server_socket = None

    def start_server(self, port=5555):
        """Start server and wait for worker connections"""
        try:
            self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.server_socket.bind(('0.0.0.0', port))
            self.server_socket.listen(max(1, self.num_nodes))
            self.server_socket.settimeout(5)  # Shorter timeout for responsiveness

            logger.info(f"Master server listening on port {port}")
            logger.info(f"Waiting for {self.num_nodes} worker node(s) to connect...")

            connected = 0
            start_wait = time.time()
            max_wait_time = 120  # Wait up to 2 minutes for workers

            while connected < self.num_nodes and (time.time() - start_wait) < max_wait_time:
                try:
                    client, addr = self.server_socket.accept()
                    client.settimeout(30)  # Set timeout for worker communications
                    self.workers.append((client, addr))
                    connected += 1
                    logger.info(f"Worker {connected} connected from {addr}")
                except socket.timeout:
                    continue
                except Exception as e:
                    logger.error(f"Error accepting connection: {e}")
                    continue

            if connected == 0:
                logger.error("No workers connected! Cannot proceed.")
                return None
            elif connected < self.num_nodes:
                logger.warning(f"Only {connected} worker(s) connected out of {self.num_nodes}")
                self.num_nodes = connected
            else:
                logger.info(f"All {self.num_nodes} workers connected successfully")

            return self.server_socket

        except Exception as e:
            logger.error(f"Failed to start server: {e}")
            return None

    def distribute_work(self):
        """Distribute URLs to workers and manage the crawling process"""
        # Add initial URL to queue
        self.url_queue.put(self.base_url)
        
        # Add high-priority pages likely to contain emails
        high_value_pages = [
            # Contact and directory pages
            f"{self.base_url}/contact/",
            f"{self.base_url}/contact-us/", 
            f"{self.base_url}/faculty/",
            f"{self.base_url}/staff/",
            f"{self.base_url}/directory/",
            f"{self.base_url}/offices/",
            f"{self.base_url}/administration/",
            
            # College faculty pages
            f"{self.base_url}/colleges/cla/faculty/",
            f"{self.base_url}/colleges/cos/faculty/",
            f"{self.base_url}/colleges/gcoe/faculty/",
            f"{self.base_url}/colleges/cob/faculty/",
            f"{self.base_url}/colleges/soe/faculty/",
            f"{self.base_url}/colleges/bagced/faculty/",
            f"{self.base_url}/colleges/col/faculty/",
            f"{self.base_url}/colleges/ccs/faculty/",
            
            # Department contact pages
            f"{self.base_url}/colleges/cla/contact/",
            f"{self.base_url}/colleges/cos/contact/",
            f"{self.base_url}/colleges/gcoe/contact/",
            f"{self.base_url}/colleges/cob/contact/",
            
            # Administrative offices
            f"{self.base_url}/offices/registrar/",
            f"{self.base_url}/offices/admissions/",
            f"{self.base_url}/offices/student-affairs/",
            f"{self.base_url}/offices/research/",
            f"{self.base_url}/offices/international/",
            f"{self.base_url}/offices/finance/",
            f"{self.base_url}/offices/library/",
            f"{self.base_url}/offices/alumni/",
            
            # Research and academic centers
            f"{self.base_url}/research/centers/",
            f"{self.base_url}/academics/undergraduate/",
            f"{self.base_url}/academics/graduate/",
        ]
    
        # Add high-value pages to front of queue
        for url in high_value_pages:
            self.url_queue.put(url)
        
        logger.info(f"Added {len(high_value_pages)} high-priority pages to queue")
        
        self.start_time = time.time()
        
        logger.info(f"Starting scraping session for {self.scraping_time} seconds")
        logger.info(f"Initial URL: {self.base_url}")

        # Start worker handler threads
        for i, (wsock, addr) in enumerate(self.workers):
            t = threading.Thread(target=self.handle_worker, args=(wsock, i, addr), daemon=True)
            t.start()
            self.worker_threads.append(t)

        # Main coordination loop
        last_stats_time = time.time()
        stats_interval = 30  # Print stats every 30 seconds

        while (time.time() - self.start_time) < self.scraping_time:
            time.sleep(1)
            
            # Print periodic statistics
            current_time = time.time()
            if current_time - last_stats_time >= stats_interval:
                elapsed = current_time - self.start_time
                remaining = self.scraping_time - elapsed
                with self.email_lock:
                    unique_emails = len(self.scraped_emails)
                with self.pages_lock:
                    pages = self.pages_scraped
                
                logger.info(f"Progress: {elapsed:.0f}s elapsed, {remaining:.0f}s remaining | "
                          f"Pages: {pages} | Emails: {unique_emails} | Queue: {self.url_queue.qsize()}")
                last_stats_time = current_time
            
            # Check if all work is done early
            if self.url_queue.empty():
                active_workers = sum(1 for t in self.worker_threads if t.is_alive())
                if active_workers == 0:
                    logger.info("All URLs processed and workers finished early")
                    break

        self.end_time = time.time()
        elapsed = self.end_time - self.start_time
        logger.info(f"Scraping session completed. Total time: {elapsed:.2f} seconds")

        # Stop all workers
        self.stop_workers()

    def handle_worker(self, wsock, worker_id: int, addr):
        """Handle communication with a single worker"""
        logger.info(f"Worker handler {worker_id} started for {addr}")
        
        try:
            while (time.time() - self.start_time) < self.scraping_time:
                # Get next URL from queue
                try:
                    url = self.url_queue.get(timeout=2)
                except queue.Empty:
                    continue

                # Check if URL already visited
                with self.visited_lock:
                    if url in self.visited_urls:
                        continue
                    self.visited_urls.add(url)

                # Send scraping task to worker
                task = {"command": "SCRAPE", "url": url}
                if not self.send_msg(wsock, task):
                    logger.warning(f"Failed to send task to worker {worker_id}")
                    break

                # Receive result from worker
                result = self.recv_msg(wsock)
                if not result:
                    logger.warning(f"Worker {worker_id} disconnected or failed to respond")
                    break

                # Process successful results
                if result.get("status") == "SUCCESS":
                    urls = result.get("urls", [])
                    emails = result.get("emails", [])

                    # Add discovered URLs to queue
                    for u in urls:
                        if self.is_same_domain(u, self.base_url):
                            with self.visited_lock:
                                if u not in self.visited_urls:
                                    self.url_queue.put(u)

                    # Merge email results
                    if emails:
                        with self.email_lock:
                            for email_data in emails:
                                self.merge_email_record(email_data)
                            self.total_emails_found += len(emails)

                    # Update page count
                    with self.pages_lock:
                        self.pages_scraped += 1

                    logger.info(f"[Worker {worker_id}] {url} -> {len(emails)} emails, {len(urls)} new URLs")
                else:
                    logger.warning(f"[Worker {worker_id}] Failed to scrape {url}")

        except Exception as e:
            logger.error(f"Worker {worker_id} handler error: {e}")
        finally:
            logger.info(f"Worker handler {worker_id} finished")

    def stop_workers(self):
        """Send stop command to all workers and wait for them to finish"""
        logger.info("Sending stop commands to workers...")
        
        for i, (wsock, addr) in enumerate(self.workers):
            try:
                self.send_msg(wsock, {"command": "STOP"})
            except Exception as e:
                logger.warning(f"Failed to send stop command to worker {i}: {e}")

        # Wait for worker threads to finish
        for i, t in enumerate(self.worker_threads):
            t.join(timeout=5)
            if t.is_alive():
                logger.warning(f"Worker thread {i} did not finish gracefully")

    def is_same_domain(self, url1, url2):
        """Check if two URLs are from the same domain"""
        try:
            domain1 = urlparse(url1).netloc.lower()
            domain2 = urlparse(url2).netloc.lower()
            return domain1 == domain2 or domain1.endswith('.' + domain2) or domain2.endswith('.' + domain1)
        except:
            return False

    def send_msg(self, sock, payload: dict):
        """Send a message to a worker"""
        try:
            data = pickle.dumps(payload)
            sock.sendall(len(data).to_bytes(4, 'big'))
            sock.sendall(data)
            return True
        except Exception as e:
            logger.error(f"Error sending message: {e}")
            return False

    def recv_msg(self, sock):
        """Receive a message from a worker"""
        try:
            # Receive message size
            size_bytes = sock.recv(4)
            if not size_bytes:
                return None
            size = int.from_bytes(size_bytes, 'big')
            
            # Receive message data
            data = b''
            while len(data) < size:
                chunk = sock.recv(min(4096, size - len(data)))
                if not chunk:
                    return None
                data += chunk
            
            return pickle.loads(data)
        except Exception as e:
            logger.error(f"Error receiving message: {e}")
            return None

    def prefer_value(self, existing: str, new: str) -> str:
        """Prefer non-empty values, and longer/more specific values when both exist"""
        existing = (existing or "").strip()
        new = (new or "").strip()
        
        if not existing:
            return new
        if not new:
            return existing
        
        # Prefer longer, more specific values
        return existing if len(existing) >= len(new) else new

    def merge_email_record(self, email_data: dict):
        """Merge email record with existing data, preferring richer information"""
        email = (email_data.get("email") or "").strip().lower()
        if not email:
            return

        existing = self.scraped_emails.get(email, {})
        
        merged = {
            "name": self.prefer_value(existing.get("name", ""), email_data.get("name", "")),
            "office": self.prefer_value(existing.get("office", ""), email_data.get("office", "")),
            "department": self.prefer_value(existing.get("department", ""), email_data.get("department", "")),
            "unit": self.prefer_value(existing.get("unit", ""), email_data.get("unit", "")),
            "source_url": self.prefer_value(existing.get("source_url", ""), email_data.get("source_url", "")),
        }
        
        self.scraped_emails[email] = merged

    def save_results(self):
        """Save results to CSV and statistics to text file"""
        outdir = "/app/output"
        os.makedirs(outdir, exist_ok=True)

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        csv_path = os.path.join(outdir, f"emails_{timestamp}.csv")
        txt_path = os.path.join(outdir, f"statistics_{timestamp}.txt")

        # Save emails to CSV
        headers = ["Email", "Name", "Office", "Department", "Unit", "SourceURL"]
        try:
            with open(csv_path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(headers)
                
                for email, info in sorted(self.scraped_emails.items()):
                    writer.writerow([
                        email,
                        info.get("name", ""),
                        info.get("office", ""),
                        info.get("department", ""),
                        info.get("unit", ""),
                        info.get("source_url", ""),
                    ])
            
            logger.info(f"Saved {len(self.scraped_emails)} emails to {csv_path}")
        except Exception as e:
            logger.error(f"Failed to save CSV: {e}")

        # Generate domain statistics
        domain_counts = defaultdict(int)
        for email in self.scraped_emails.keys():
            try:
                domain = email.split("@", 1)[-1].lower()
                domain_counts[domain] += 1
            except:
                continue

        # Save statistics
        try:
            with open(txt_path, "w", encoding="utf-8") as f:
                f.write("Distributed Email Web Scraper - Session Statistics\n")
                f.write("=" * 60 + "\n")
                f.write(f"Target Website: {self.base_url}\n")
                f.write(f"Scraping Duration: {(self.end_time - self.start_time):.2f} seconds\n")
                f.write(f"Worker Nodes Used: {self.num_nodes}\n")
                f.write(f"Pages Successfully Scraped: {self.pages_scraped}\n")
                f.write(f"Total Email Instances Found: {self.total_emails_found}\n")
                f.write(f"Unique Email Addresses: {len(self.scraped_emails)}\n")
                f.write(f"URLs Discovered: {len(self.visited_urls)}\n")
                f.write(f"Average Emails per Page: {self.total_emails_found / max(1, self.pages_scraped):.2f}\n")
                f.write("\n")
                f.write("Email Distribution by Domain:\n")
                f.write("-" * 30 + "\n")
                
                for domain, count in sorted(domain_counts.items(), key=lambda x: (-x[1], x[0])):
                    f.write(f"  {domain}: {count} addresses\n")
                
                f.write("\n")
                f.write("Sample Email Addresses Found:\n")
                f.write("-" * 30 + "\n")
                sample_emails = list(self.scraped_emails.keys())[:10]
                for email in sample_emails:
                    info = self.scraped_emails[email]
                    f.write(f"  {email}")
                    if info.get("name"):
                        f.write(f" - {info['name']}")
                    if info.get("department"):
                        f.write(f" ({info['department']})")
                    f.write("\n")
                
                if len(self.scraped_emails) > 10:
                    f.write(f"  ... and {len(self.scraped_emails) - 10} more\n")

            logger.info(f"Saved statistics to {txt_path}")
        except Exception as e:
            logger.error(f"Failed to save statistics: {e}")

        # Print console summary
        self.print_summary()

    def print_summary(self):
        """Print final summary to console"""
        print("\n" + "=" * 70)
        print("DISTRIBUTED EMAIL SCRAPER - SESSION COMPLETED")
        print("=" * 70)
        print(f"Target Website: {self.base_url}")
        print(f"Scraping Duration: {(self.end_time - self.start_time):.2f} seconds")
        print(f"Worker Nodes Used: {self.num_nodes}")
        print(f"Pages Scraped: {self.pages_scraped}")
        print(f"Unique Email Addresses: {len(self.scraped_emails)}")
        print(f"Total Email Instances: {self.total_emails_found}")
        
        if self.pages_scraped > 0:
            print(f"Average Emails per Page: {self.total_emails_found / self.pages_scraped:.2f}")
        
        print(f"URLs Processed: {len(self.visited_urls)}")
        print(f"Output Directory: /app/output/")
        
        # Show some sample emails
        if self.scraped_emails:
            print("\nSample Email Addresses Found:")
            print("-" * 35)
            sample_emails = list(self.scraped_emails.keys())[:5]
            for email in sample_emails:
                info = self.scraped_emails[email]
                print(f"  • {email}")
                if info.get("name"):
                    print(f"    Name: {info['name']}")
                if info.get("department"):
                    print(f"    Department: {info['department']}")
                if info.get("office"):
                    print(f"    Office: {info['office']}")
                print()
            
            if len(self.scraped_emails) > 5:
                print(f"  ... and {len(self.scraped_emails) - 5} more email addresses")
        
        print("=" * 70 + "\n")

    def cleanup(self):
        """Clean up resources"""
        # Close worker connections
        for wsock, addr in self.workers:
            try:
                wsock.close()
            except:
                pass
        
        # Close server socket
        if self.server_socket:
            try:
                self.server_socket.close()
            except:
                pass

    def run(self, port=5555):
        """Main execution method"""
        logger.info("Starting Distributed Email Web Scraper - Master Node")
        logger.info(f"Target URL: {self.base_url}")
        logger.info(f"Scraping time: {self.scraping_time} seconds ({self.scraping_time/60:.1f} minutes)")
        logger.info(f"Expected workers: {self.num_nodes}")
        
        try:
            # Start server and wait for workers
            server = self.start_server(port)
            if not server or len(self.workers) == 0:
                logger.error("Failed to establish worker connections. Exiting.")
                return

            # Begin distributed scraping
            self.distribute_work()
            
            # Save results
            self.save_results()
            
        except KeyboardInterrupt:
            logger.info("Received interrupt signal. Stopping...")
            self.end_time = time.time()
            self.stop_workers()
            
        except Exception as e:
            logger.error(f"Unexpected error: {e}")
            
        finally:
            # Clean up
            self.cleanup()
            logger.info("Master node shutdown complete")


def main():
    parser = argparse.ArgumentParser(description="Distributed Email Web Scraper - Master Node")
    parser.add_argument('--url', default='https://www.dlsu.edu.ph', 
                       help='Target website URL to scrape')
    parser.add_argument('--time', type=int, default=5, 
                       help='Scraping duration in minutes')
    parser.add_argument('--nodes', type=int, default=2, 
                       help='Number of worker nodes to wait for')
    parser.add_argument('--port', type=int, default=5555, 
                       help='Master server port')
    
    args = parser.parse_args()

    # Validate arguments
    if args.time <= 0:
        print("Error: Scraping time must be positive")
        return
    
    if args.nodes <= 0:
        print("Error: Number of nodes must be positive")
        return

    logger.info("Initializing Distributed Email Web Scraper")
    logger.info(f"Configuration: URL={args.url}, Time={args.time}min, Nodes={args.nodes}")

    # Create and run master node
    master = MasterNode(args.url, args.time, args.nodes)
    master.run(port=args.port)


if __name__ == "__main__":
    main()