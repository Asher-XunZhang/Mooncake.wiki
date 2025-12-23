```python
#!/usr/bin/env python3
"""
HTTP request sending script
Supports custom IP, port, request count, prompt length, and prefix similarity configuration
"""

import argparse
import requests
import json
import random
import string
import time
import sys
from typing import List, Tuple
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading


@dataclass
class RequestConfig:
    """Request configuration data class"""
    ip: str
    port: int
    count: int
    prompt_length: int
    prefix_similarity: int
    max_tokens: int = 100
    top_k: int = -1
    top_p: float = 1.0
    temperature: float = 0.0
    stream: bool = False


class RequestSender:
    """HTTP request sender"""
    
    def __init__(self, config: RequestConfig):
        self.config = config
        self.base_url = f"http://{config.ip}:{config.port}/v1/completions"
        self.headers = {"Content-Type": "application/json"}
        self.lock = threading.Lock()
        self.stats = {
            "total_requests": 0,
            "successful_requests": 0,
            "failed_requests": 0,
            "total_time": 0.0
        }
    
    def generate_prompt(self, request_index: int) -> str:
        """
        Generate prompt string based on configuration
        
        Args:
            request_index: Request sequence number, used to differentiate prompts for different requests
            
        Returns:
            Prompt string
        """
        prompt_length = self.config.prompt_length
        
        # Calculate same prefix length
        same_prefix_length = int(prompt_length * self.config.prefix_similarity / 100)
        
        # Generate same prefix part
        if same_prefix_length > 0:
            # Generate same prefix for all requests
            if not hasattr(self, '_common_prefix'):
                # Create character set containing letters, digits, and spaces
                charset = string.ascii_letters + string.digits + " "
                self._common_prefix = ''.join(
                    random.choice(charset) for _ in range(same_prefix_length)
                )
            same_part = self._common_prefix
        else:
            same_part = ""
            same_prefix_length = 0
        
        # Generate random suffix part
        random_length = prompt_length - same_prefix_length
        if random_length > 0:
            charset = string.ascii_letters + string.digits + " "
            random_part = ''.join(
                random.choice(charset) for _ in range(random_length)
            )
            
            # If prefix is empty, the entire string is random
            if not same_part:
                return random_part
            return same_part + random_part
        
        print(f">>>>{same_part}")
        return same_part
    
    def create_request_data(self, prompt: str) -> dict:
        """Create request data dictionary"""
        return {
            "prompt": prompt,
            "max_tokens": self.config.max_tokens,
            "top_k": self.config.top_k,
            "top_p": self.config.top_p,
            "temperature": self.config.temperature,
            "stream": self.config.stream
        }
    
    def send_request(self, request_idx: int) -> Tuple[bool, float, str]:
        """
        Send a single HTTP request
        
        Returns:
            (success, elapsed_time, response_info)
        """
        prompt = self.generate_prompt(request_idx)
        data = self.create_request_data(prompt)
        
        start_time = time.time()
        try:
            response = requests.post(
                self.base_url,
                headers=self.headers,
                data=json.dumps(data),
                timeout=10
            )
            elapsed = time.time() - start_time
            
            if response.status_code == 200:
                return True, elapsed, f"Request {request_idx}: Success ({elapsed:.2f} seconds)"
            else:
                return False, elapsed, f"Request {request_idx}: Failed - Status code {response.status_code}"
                
        except requests.exceptions.RequestException as e:
            elapsed = time.time() - start_time
            return False, elapsed, f"Request {request_idx}: Exception - {str(e)}"
    
    def send_requests_sequential(self) -> dict:
        """Send all requests sequentially"""
        print(f"Starting to send {self.config.count} requests to {self.base_url}")
        print(f"Prompt length: {self.config.prompt_length}, Prefix similarity: {self.config.prefix_similarity}%")
        print("-" * 50)
        
        start_total = time.time()
        
        for i in range(self.config.count):
            success, elapsed, msg = self.send_request(i)
            
            with self.lock:
                self.stats["total_requests"] += 1
                if success:
                    self.stats["successful_requests"] += 1
                else:
                    self.stats["failed_requests"] += 1
                self.stats["total_time"] += elapsed
            
            print(msg)
        
        self.stats["total_time"] = time.time() - start_total
        return self.stats
    
    def send_requests_parallel(self, max_workers: int = 5) -> dict:
        """Send all requests in parallel"""
        print(f"Starting parallel sending of {self.config.count} requests to {self.base_url}")
        print(f"Concurrency: {max_workers}")
        print(f"Prompt length: {self.config.prompt_length}, Prefix similarity: {self.config.prefix_similarity}%")
        print("-" * 50)
        
        start_total = time.time()
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # Submit all tasks
            future_to_idx = {
                executor.submit(self.send_request, i): i 
                for i in range(self.config.count)
            }
            
            # Process completed tasks
            for future in as_completed(future_to_idx):
                idx = future_to_idx[future]
                try:
                    success, elapsed, msg = future.result()
                    
                    with self.lock:
                        self.stats["total_requests"] += 1
                        if success:
                            self.stats["successful_requests"] += 1
                        else:
                            self.stats["failed_requests"] += 1
                        self.stats["total_time"] += elapsed
                    
                    print(msg)
                    
                except Exception as e:
                    with self.lock:
                        self.stats["total_requests"] += 1
                        self.stats["failed_requests"] += 1
                    print(f"Request {idx}: Execution exception - {str(e)}")
        
        self.stats["total_time"] = time.time() - start_total
        return self.stats
    
    def print_statistics(self):
        """Print statistics"""
        print("\n" + "=" * 50)
        print("Request statistics:")
        print(f"  Total requests: {self.stats['total_requests']}")
        print(f"  Successful requests: {self.stats['successful_requests']}")
        print(f"  Failed requests: {self.stats['failed_requests']}")
        print(f"  Total time: {self.stats['total_time']:.2f} seconds")
        if self.stats['total_requests'] > 0:
            print(f"  Average time per request: {self.stats['total_time']/self.stats['total_requests']:.2f} seconds")
            print(f"  QPS: {self.stats['total_requests']/self.stats['total_time']:.2f}")
        
        # Success rate
        if self.stats['total_requests'] > 0:
            success_rate = (self.stats['successful_requests'] / self.stats['total_requests']) * 100
            print(f"  Success rate: {success_rate:.2f}%")


def parse_arguments():
    """Parse command line arguments"""
    parser = argparse.ArgumentParser(
        description="HTTP request sending script supporting custom parameters for POST requests",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s
  %(prog)s --ip 192.168.1.100 --port 9000
  %(prog)s --count 10 --prompt-length 200
  %(prog)s --prefix-similarity 50 --parallel
  %(prog)s -i 192.168.1.100 -p 8080 -c 5 -l 150 -s 75 --parallel --max-workers 10
        """
    )
    
    # Network parameters
    parser.add_argument(
        "--ip", "-i",
        type=str,
        default="127.0.0.1",
        help="Target server IP address (default: 127.0.0.1)"
    )
    
    parser.add_argument(
        "--port", "-p",
        type=int,
        default=8080,
        help="Target server port (default: 8080)"
    )
    
    # Request parameters
    parser.add_argument(
        "--count", "-c",
        type=int,
        default=1,
        help="Number of requests to send (default: 1)"
    )
    
    parser.add_argument(
        "--prompt-length", "-l",
        type=int,
        default=100,
        help="Prompt character length for each request (default: 100)"
    )
    
    parser.add_argument(
        "--prefix-similarity", "-s",
        type=int,
        default=0,
        choices=range(0, 101),
        metavar="[0-100]",
        help="Percentage of request prefix similarity, 0 means completely different, 100 means identical (default: 0)"
    )
    
    # Performance parameters
    parser.add_argument(
        "--parallel", "-P",
        action="store_true",
        help="Enable parallel sending mode"
    )
    
    parser.add_argument(
        "--max-workers",
        type=int,
        default=5,
        help="Maximum number of threads in parallel mode (default: 5)"
    )
    
    # Other parameters
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Only display configuration, do not send actual requests"
    )
    
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        help="Display verbose output"
    )
    
    return parser.parse_args()


def main():
    """Main function"""
    args = parse_arguments()
    
    # Validate parameters
    if args.count <= 0:
        print("Error: Request count must be greater than 0", file=sys.stderr)
        sys.exit(1)
    
    if args.prompt_length <= 0:
        print("Error: Prompt length must be greater than 0", file=sys.stderr)
        sys.exit(1)
    
    # Create configuration object
    config = RequestConfig(
        ip=args.ip,
        port=args.port,
        count=args.count,
        prompt_length=args.prompt_length,
        prefix_similarity=args.prefix_similarity
    )
    
    # Display configuration
    print("=" * 50)
    print("Request configuration:")
    print(f"  Target URL: http://{config.ip}:{config.port}/v1/completions")
    print(f"  Request count: {config.count}")
    print(f"  Prompt length: {config.prompt_length} characters")
    print(f"  Prefix similarity: {config.prefix_similarity}%")
    print(f"  Other parameters: max_tokens={config.max_tokens}, temperature={config.temperature}")
    print(f"  Sending mode: {'Parallel' if args.parallel else 'Sequential'}")
    if args.parallel:
        print(f"  Concurrent threads: {args.max_workers}")
    print("=" * 50)
    
    if args.dry_run:
        print("Dry-run mode: Not sending actual requests")
        sys.exit(0)
    
    # Create sender
    sender = RequestSender(config)
    
    # Send requests
    try:
        if args.parallel:
            stats = sender.send_requests_parallel(max_workers=args.max_workers)
        else:
            stats = sender.send_requests_sequential()
        
        # Display statistics
        sender.print_statistics()
        
    except KeyboardInterrupt:
        print("\n\nProgram interrupted by user")
        sys.exit(0)
    except Exception as e:
        print(f"\nError occurred: {str(e)}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
```