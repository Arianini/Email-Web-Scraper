#!/usr/bin/env python3
"""
Worker Node - Based on Working Code Logic
- Handles Cloudflare email protection
- Uses async requests for better performance
- Broader email detection then filters for DLSU
- Better link extraction
"""

import socket
import pickle
import re
import time
import logging
import argparse
import asyncio
import aiohttp
import warnings
from urllib.parse import urljoin, urlparse
from bs4 import BeautifulSoup, XMLParsedAsHTMLWarning

# Suppress BeautifulSoup warnings
warnings.filterwarnings("ignore", category=XMLParsedAsHTMLWarning)

# ------------ Logging ------------
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger("worker")

# Email and link patterns (based on working code)
EMAIL_REGEX = r"[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+"
DLSU_LINK_REGEX = r"https?://(?:[a-zA-Z0-9.-]+\.)?dlsu[^\s\"'>)]+"

class WorkerNode:
    def __init__(self, master_host, master_port):
        self.master_host = master_host
        self.master_port = master_port
        self.sock = None
        self.running = True

    def connect_to_master(self):
        max_retries = 10
        for attempt in range(max_retries):
            try:
                self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                self.sock.settimeout(30)
                logger.info(f"Connecting to {self.master_host}:{self.master_port} (attempt {attempt + 1})")
                self.sock.connect((self.master_host, self.master_port))
                logger.info(f"Connected to master successfully")
                return True
            except Exception as e:
                logger.warning(f"Connection attempt {attempt + 1} failed: {e}")
                if self.sock:
                    try:
                        self.sock.close()
                    except:
                        pass
                if attempt < max_retries - 1:
                    time.sleep(3)
        
        logger.error("Failed to connect to master")
        return False

    def recv_msg(self):
        try:
            size_bytes = self.sock.recv(4)
            if not size_bytes:
                return None
            size = int.from_bytes(size_bytes, 'big')
            data = b''
            while len(data) < size:
                chunk = self.sock.recv(min(4096, size - len(data)))
                if not chunk:
                    return None
                data += chunk
            return pickle.loads(data)
        except Exception as e:
            logger.error(f"Error receiving message: {e}")
            return None

    def send_msg(self, payload: dict):
        try:
            data = pickle.dumps(payload)
            self.sock.sendall(len(data).to_bytes(4, 'big'))
            self.sock.sendall(data)
        except Exception as e:
            logger.error(f"Error sending message: {e}")

    def decode_cfemail(self, cfemail):
        """Decode Cloudflare protected emails (from working code)"""
        try:
            r = int(cfemail[:2], 16)
            return "".join(
                chr(int(cfemail[i : i + 2], 16) ^ r) for i in range(2, len(cfemail), 2)
            )
        except:
            return ""

    def collect_emails(self, html):
        """Collect emails using the working code's approach"""
        soup = BeautifulSoup(html, "lxml")
        emails = set()

        # First: Handle Cloudflare protected emails
        for tag in soup.find_all("a", class_="__cf_email__"):
            cfemail = tag.get("data-cfemail")
            if cfemail:
                decoded_email = self.decode_cfemail(cfemail)
                if decoded_email:
                    emails.add(decoded_email)
                    logger.info(f"Found Cloudflare protected email: {decoded_email}")

        # Second: Find all emails using regex, then filter for DLSU
        all_emails = re.findall(EMAIL_REGEX, html)
        for email in all_emails:
            email_lower = email.lower()
            if 'dlsu.edu.ph' in email_lower or 'delasalle.ph' in email_lower:
                emails.add(email_lower)
                logger.info(f"Found DLSU email: {email_lower}")

        # Third: Check page text as well
        page_text = soup.get_text()
        text_emails = re.findall(EMAIL_REGEX, page_text)
        for email in text_emails:
            email_lower = email.lower()
            if 'dlsu.edu.ph' in email_lower or 'delasalle.ph' in email_lower:
                emails.add(email_lower)

        return list(emails)

    def extract_links(self, html):
        """Extract DLSU links using the working code's approach"""
        found_links = re.findall(DLSU_LINK_REGEX, html)
        final_links = set()
        
        for link in found_links:
            # Clean up the link
            link = link.rstrip('.,;:!?)')  # Remove trailing punctuation
            if link.endswith('/'):
                final_links.add(link)
            else:
                final_links.add(link + '/' if not link.endswith(('.pdf', '.doc', '.jpg', '.png')) else link)
        
        return list(final_links)

    def extract_page_info(self, soup, url):
        """Extract department/office information from page"""
        department = ""
        office = ""
        
        # Get page title
        title_tag = soup.find('title')
        title_text = title_tag.get_text().strip() if title_tag else ""
        
        # Get main headings
        headings = []
        for tag in ['h1', 'h2']:
            for h in soup.find_all(tag):
                h_text = h.get_text().strip()
                if h_text and len(h_text) > 3:
                    headings.append(h_text)
        
        # Combine all text for analysis
        all_text = f"{title_text} | {' | '.join(headings[:3])}"
        
        # Department keywords (expanded based on DLSU structure)
        dept_keywords = {
            'college of liberal arts': 'College of Liberal Arts',
            'liberal arts': 'College of Liberal Arts',
            'cla': 'College of Liberal Arts',
            'college of science': 'College of Science', 
            'science': 'College of Science',
            'cos': 'College of Science',
            'gokongwei college of engineering': 'Gokongwei College of Engineering',
            'college of engineering': 'Gokongwei College of Engineering',
            'engineering': 'Gokongwei College of Engineering',
            'gcoe': 'Gokongwei College of Engineering',
            'college of business': 'Ramon V. del Rosario College of Business',
            'business': 'Ramon V. del Rosario College of Business',
            'cob': 'Ramon V. del Rosario College of Business',
            'school of economics': 'School of Economics',
            'economics': 'School of Economics',
            'soe': 'School of Economics',
            'college of education': 'Br. Andrew Gonzalez FSC College of Education',
            'education': 'Br. Andrew Gonzalez FSC College of Education',
            'bagced': 'Br. Andrew Gonzalez FSC College of Education',
            'college of law': 'College of Law',
            'law': 'College of Law',
            'computer studies': 'College of Computer Studies',
            'ccs': 'College of Computer Studies',
        }
        
        # Office keywords
        office_keywords = {
            'registrar': 'Office of the University Registrar',
            'admissions': 'Admissions Office',
            'student affairs': 'Office of Student Affairs',
            'osa': 'Office of Student Affairs', 
            'library': 'University Library',
            'research': 'Research Office',
            'international': 'International Relations Office',
            'president': 'Office of the President',
            'chancellor': 'Office of the Chancellor',
            'finance': 'Finance Office',
            'human resources': 'Human Resources Development Office',
            'hr': 'Human Resources Development Office',
            'marketing': 'Marketing Communications Office',
            'alumni': 'Alumni Relations Office',
        }
        
        all_text_lower = all_text.lower()
        
        # Find department
        for keyword, full_name in dept_keywords.items():
            if keyword in all_text_lower:
                department = full_name
                break
        
        # Find office  
        for keyword, full_name in office_keywords.items():
            if keyword in all_text_lower:
                office = full_name
                break
        
        return department, office, title_text

    def extract_name_from_email(self, email):
        """Extract probable name from email local part (from working code logic)"""
        local_part = email.split('@')[0]
        
        # Check if it looks like a name (has dots separating parts)
        if '.' in local_part:
            parts = local_part.split('.')
            if len(parts) >= 2:
                # Assume first.last format
                name_parts = [part.capitalize() for part in parts if part.isalpha() and len(part) > 1]
                if len(name_parts) >= 2:
                    return ' '.join(name_parts)
        
        return ""

    async def fetch_url(self, session, url):
        """Async URL fetching (from working code)"""
        try:
            async with session.get(url, timeout=15) as response:
                if response.status == 200:
                    html = await response.text()
                    return html, str(response.url)
        except Exception as e:
            logger.warning(f"Error fetching {url}: {e}")
        return None, None

    async def process_urls_batch(self, urls):
        """Process multiple URLs asynchronously"""
        results = []
        all_new_urls = []
        
        # Filter out non-HTML URLs
        html_urls = [url for url in urls if not url.lower().endswith(
            ('.pdf', '.doc', '.docx', '.xls', '.xlsx', '.ppt', '.pptx', '.zip', '.jpg', '.png', '.gif')
        )]
        
        if not html_urls:
            return results, all_new_urls
        
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=20),
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
        ) as session:
            
            # Fetch all URLs concurrently
            tasks = [self.fetch_url(session, url) for url in html_urls]
            responses = await asyncio.gather(*tasks, return_exceptions=True)
            
            for i, (html, final_url) in enumerate(responses):
                if html and final_url:
                    original_url = html_urls[i]
                    
                    # Extract emails
                    emails = self.collect_emails(html)
                    
                    # Extract new links
                    new_links = self.extract_links(html)
                    all_new_urls.extend(new_links)
                    
                    if emails:
                        logger.info(f"Found {len(emails)} emails on {original_url}")
                        
                        # Parse page for context
                        soup = BeautifulSoup(html, "lxml")
                        department, office, title = self.extract_page_info(soup, final_url)
                        
                        # Create email records
                        for email in emails:
                            name = self.extract_name_from_email(email)
                            
                            results.append({
                                "email": email,
                                "name": name,
                                "office": office,
                                "department": department,
                                "unit": "",
                                "source_url": final_url
                            })
        
        return results, all_new_urls

    def run(self):
        if not self.connect_to_master():
            logger.error("Failed to connect to master")
            return
        
        logger.info("Worker node started, waiting for tasks...")
        
        while self.running:
            msg = self.recv_msg()
            if not msg:
                logger.warning("Lost connection to master")
                break
            
            command = msg.get("command")
            
            if command == "SCRAPE":
                url = msg.get("url")
                logger.debug(f"Processing: {url}")
                
                result = {
                    "status": "FAILURE",
                    "url": url,
                    "emails": [],
                    "urls": []
                }
                
                try:
                    # Process single URL using async approach
                    emails, urls = asyncio.run(self.process_urls_batch([url]))
                    
                    result.update({
                        "status": "SUCCESS",
                        "emails": emails,
                        "urls": urls
                    })
                    
                    if emails:
                        logger.info(f"SUCCESS: {len(emails)} emails from {url}")
                        
                except Exception as e:
                    logger.error(f"Error processing {url}: {e}")
                
                self.send_msg(result)
            
            elif command == "STOP":
                logger.info("Received stop command")
                self.running = False
                break
        
        if self.sock:
            try:
                self.sock.close()
            except:
                pass
        logger.info("Worker node stopped")


def main():
    parser = argparse.ArgumentParser(description="DLSU Email Scraper Worker (Working Code Logic)")
    parser.add_argument('--master-host', default='master', help='Master hostname')
    parser.add_argument('--master-port', type=int, default=5555, help='Master port')
    args = parser.parse_args()
    
    logger.info("Starting worker node with working code logic")
    
    worker = WorkerNode(args.master_host, args.master_port)
    worker.run()


if __name__ == "__main__":
    main()