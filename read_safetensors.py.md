```python
#!/usr/bin/env python3
"""
safetensors文件查看工具
"""

import argparse
import fnmatch
import sys
import os
import re
import time
import gc
import warnings
import threading
import hashlib
from pathlib import Path
from typing import List, Optional, Tuple, Union, Dict, Any, Set, Iterator, Pattern
from collections import defaultdict
from functools import lru_cache, wraps
from concurrent.futures import ThreadPoolExecutor, as_completed
import numpy as np
from contextlib import contextmanager

try:
    from safetensors import safe_open, SafetensorError
    import torch
    from tqdm import tqdm
except ImportError:
    print("错误: 需要安装必要的库。请运行: pip install safetensors torch tqdm")
    sys.exit(1)

# ============================================================================
# 常量定义
# ============================================================================

SUPPORTED_FRAMEWORKS = ["pt", "flax", "tf"]
DEFAULT_FRAMEWORK = "pt"
DEFAULT_DEVICE = "cpu"
DEFAULT_VALUE_LIMIT = 5
PRINT_BATCH_SIZE = 50
CACHE_SIZE = 256
MAX_WORKERS = 4
CHUNK_SIZE = 1024 * 1024
ZERO_CHECK_CHUNK_SIZE = 100000  # 零值检查的分块大小

# 数据类型到字节大小的映射
DTYPE_BYTES = {
    'bfloat16': 2, 'float16': 2,
    'float32': 4, 'float64': 8,
    'int8': 1, 'uint8': 1, 'int16': 2, 'uint16': 2,
    'int32': 4, 'uint32': 4, 'int64': 8, 'uint64': 8,
    'bool': 1
}

# 默认分组显示设置
MAX_KEYS_PER_GROUP = 20
MAX_GROUPS_TO_SHOW = 10
COMPRESS_LEVEL = -1  # 压缩级别：0-不压缩, 1-低，2-中，3-高

# 禁用Python警告
warnings.filterwarnings('ignore')

# ============================================================================
# 高级缓存系统
# ============================================================================

class CacheSystem:
    """高级缓存系统"""
    
    def __init__(self, maxsize=1024, ttl=300):
        self.maxsize = maxsize
        self.ttl = ttl
        self._cache = {}
        self._access_time = {}
        self._hits = 0
        self._misses = 0
    
    def get(self, key, default=None):
        """获取缓存值"""
        if key in self._cache:
            value, timestamp = self._cache[key]
            if time.time() - timestamp <= self.ttl:
                self._access_time[key] = time.time()
                self._hits += 1
                return value
        self._misses += 1
        return default
    
    def set(self, key, value):
        """设置缓存值"""
        if len(self._cache) >= self.maxsize:
            oldest_key = min(self._access_time, key=self._access_time.get)
            del self._cache[oldest_key]
            del self._access_time[oldest_key]
        
        self._cache[key] = (value, time.time())
        self._access_time[key] = time.time()
    
    def clear(self):
        """清空缓存"""
        self._cache.clear()
        self._access_time.clear()
        self._hits = 0
        self._misses = 0
    
    def stats(self):
        """获取缓存统计"""
        total = self._hits + self._misses
        hit_rate = self._hits / total if total > 0 else 0
        return {
            'size': len(self._cache),
            'hits': self._hits,
            'misses': self._misses,
            'hit_rate': hit_rate
        }

# ============================================================================
# 零值检查工具类
# ============================================================================

class ZeroValueChecker:
    """零值检查工具类"""
    
    @staticmethod
    def is_zero_tensor(tensor, threshold: float = 0.0) -> bool:
        """
        检查张量是否全为零（在阈值内）
        
        参数:
            tensor: 输入张量
            threshold: 容差阈值，如果绝对值的最大值小于等于阈值，则认为是零
            
        返回:
            bool: 是否全为零
        """
        try:
            # 尝试使用内置方法进行尽早退出检查
            if hasattr(tensor, 'numpy'):
                # 对于PyTorch张量，使用其内置方法
                if hasattr(tensor, 'abs'):
                    try:
                        max_val = tensor.abs().max().item()
                        return max_val <= threshold
                    except Exception:
                        pass
            
            tensor_np = TensorConverter.to_numpy(tensor)
            
            if tensor_np.size == 0:
                return True
            
            # 分块检查大张量
            if tensor_np.size > ZERO_CHECK_CHUNK_SIZE:
                return ZeroValueChecker._is_zero_tensor_chunked(tensor_np, threshold)
            else:
                # 小张量直接检查
                if threshold == 0.0:
                    return not np.any(tensor_np != 0)
                else:
                    return not np.any(np.abs(tensor_np) > threshold)
            
        except Exception as e:
            print(f"警告: 检查零值时出错: {e}")
            return False
    
    @staticmethod
    def _is_zero_tensor_chunked(tensor_np: np.ndarray, threshold: float = 0.0) -> bool:
        """分块检查大张量是否全为零"""
        if threshold == 0.0:
            for i in range(0, tensor_np.size, ZERO_CHECK_CHUNK_SIZE):
                chunk = tensor_np.flat[i:i+ZERO_CHECK_CHUNK_SIZE]
                if np.any(chunk != 0):
                    return False
        else:
            for i in range(0, tensor_np.size, ZERO_CHECK_CHUNK_SIZE):
                chunk = tensor_np.flat[i:i+ZERO_CHECK_CHUNK_SIZE]
                if np.any(np.abs(chunk) > threshold):
                    return False
        return True
    
    @staticmethod
    def get_zero_fraction(tensor, threshold: float = 0.0) -> float:
        """
        获取张量中零值的比例
        
        参数:
            tensor: 输入张量
            threshold: 容差阈值
            
        返回:
            float: 零值比例 (0.0到1.0之间)
        """
        try:
            tensor_np = TensorConverter.to_numpy(tensor)
            
            if tensor_np.size == 0:
                return 1.0
            
            # 计算零值数量
            if threshold == 0.0:
                zero_count = np.count_nonzero(tensor_np == 0)
            else:
                zero_count = np.count_nonzero(np.abs(tensor_np) <= threshold)
            
            return zero_count / tensor_np.size
            
        except Exception as e:
            print(f"警告: 计算零值比例时出错: {e}")
            return 0.0
    
    @staticmethod
    def calculate_deterministic_stats(tensor) -> Dict[str, Any]:
        """
        确定性计算统计信息（避免随机抽样）
        """
        tensor_np = TensorConverter.to_numpy(tensor)
        
        if tensor_np.size == 0:
            return {
                'shape': tensor.shape if hasattr(tensor, 'shape') else 'unknown',
                'dtype': str(tensor.dtype) if hasattr(tensor, 'dtype') else 'unknown',
                'size': 0,
                'min': 0.0, 'max': 0.0, 'mean': 0.0, 'std': 0.0,
                'total_memory_mb': 0.0
            }
        
        try:
            shape = tensor.shape
            dtype_str = str(tensor.dtype)
            
            # 对于大张量，使用分块计算确定性的统计
            if tensor_np.size > 1000000:
                # 分块计算最小值、最大值
                min_val = np.inf
                max_val = -np.inf
                sum_val = 0.0
                sum_sq_val = 0.0
                count = 0
                
                for i in range(0, tensor_np.size, ZERO_CHECK_CHUNK_SIZE):
                    chunk = tensor_np.flat[i:i+ZERO_CHECK_CHUNK_SIZE]
                    chunk_min = np.min(chunk)
                    chunk_max = np.max(chunk)
                    chunk_sum = np.sum(chunk)
                    chunk_sum_sq = np.sum(chunk * chunk)
                    chunk_count = len(chunk)
                    
                    if chunk_min < min_val:
                        min_val = chunk_min
                    if chunk_max > max_val:
                        max_val = chunk_max
                    
                    sum_val += chunk_sum
                    sum_sq_val += chunk_sum_sq
                    count += chunk_count
                
                mean_val = sum_val / count
                # 使用在线算法计算方差
                variance = (sum_sq_val / count) - (mean_val * mean_val)
                std_val = np.sqrt(variance) if variance > 0 else 0.0
            else:
                # 小张量直接计算
                min_val = float(np.min(tensor_np))
                max_val = float(np.max(tensor_np))
                mean_val = float(np.mean(tensor_np))
                std_val = float(np.std(tensor_np))
            
            element_size = TensorConverter.get_dtype_size(dtype_str)
            total_memory_mb = (tensor_np.size * element_size) / (1024 * 1024)
            
            return {
                'shape': shape,
                'dtype': dtype_str,
                'size': tensor_np.size,
                'min': min_val,
                'max': max_val,
                'mean': mean_val,
                'std': std_val,
                'total_memory_mb': total_memory_mb
            }
            
        except Exception as e:
            print(f"警告: 计算统计信息时出错: {e}")
            return {
                'shape': tensor.shape if hasattr(tensor, 'shape') else 'unknown',
                'dtype': str(tensor.dtype) if hasattr(tensor, 'dtype') else 'unknown',
                'size': 'unknown',
                'min': 'N/A', 'max': 'N/A', 'mean': 'N/A', 'std': 'N/A',
                'total_memory_mb': 'N/A'
            }
    
    @staticmethod
    def find_zero_keys(file_path: Path, keys: List[str], threshold: float = 0.0, 
                       show_stats: bool = False, parallel: bool = False) -> Dict[str, Dict[str, Any]]:
        """
        查找所有全为零的键
        
        返回:
            Dict[str, Dict[str, Any]]: 键名到详细信息的映射
        """
        if parallel and len(keys) > 100:
            return ZeroValueChecker._find_zero_keys_parallel(file_path, keys, threshold, show_stats)
        
        zero_keys = {}
        
        # 使用独立的文件句柄
        with safe_open(file_path, framework="pt", device="cpu") as file_handle:
            for i, key in enumerate(tqdm(keys, desc="串行查找零值键", unit="key"), 1):
                try:
                    tensor = file_handle.get_tensor(key)
                    
                    if ZeroValueChecker.is_zero_tensor(tensor, threshold):
                        shape = tensor.shape
                        dtype_str = str(tensor.dtype)
                        element_size = TensorConverter.get_dtype_size(dtype_str)
                        total_memory_mb = (tensor.numel() * element_size) / (1024 * 1024)
                        
                        info = {
                            'shape': shape,
                            'dtype': dtype_str,
                            'num_elements': tensor.numel(),
                            'memory_mb': total_memory_mb,
                            'zero_fraction': 1.0
                        }
                        
                        if show_stats:
                            # 使用确定性的统计计算方法
                            stats = ZeroValueChecker.calculate_deterministic_stats(tensor)
                            info.update(stats)
                        
                        zero_keys[key] = info
                        
                except Exception as e:
                    print(f"警告: 检查键 '{key}' 时出错: {e}")
        
        return zero_keys
    
    @staticmethod
    def _find_zero_keys_parallel(file_path: Path, keys: List[str], threshold: float = 0.0,
                                show_stats: bool = False) -> Dict[str, Dict[str, Any]]:
        """并行查找零值键 - 每个线程使用独立的文件句柄"""
        zero_keys = {}
        zero_keys_lock = threading.Lock()
        
        def process_key(key):
            try:
                # 每个线程使用独立的文件句柄
                with safe_open(file_path, framework="pt", device="cpu") as file_handle:
                    tensor = file_handle.get_tensor(key)
                    
                    if ZeroValueChecker.is_zero_tensor(tensor, threshold):
                        shape = tensor.shape
                        dtype_str = str(tensor.dtype)
                        element_size = TensorConverter.get_dtype_size(dtype_str)
                        total_memory_mb = (tensor.numel() * element_size) / (1024 * 1024)
                        
                        info = {
                            'shape': shape,
                            'dtype': dtype_str,
                            'num_elements': tensor.numel(),
                            'memory_mb': total_memory_mb,
                            'zero_fraction': 1.0
                        }
                        
                        if show_stats:
                            # 使用确定性的统计计算方法
                            stats = ZeroValueChecker.calculate_deterministic_stats(tensor)
                            info.update(stats)
                        
                        with zero_keys_lock:
                            zero_keys[key] = info
                            
            except Exception as e:
                print(f"警告: 检查键 '{key}' 时出错: {e}")
        
        # 并行处理
        with ThreadPoolExecutor(max_workers=min(MAX_WORKERS, len(keys))) as executor:
            futures = {executor.submit(process_key, key): key for key in keys}
            
            # 使用tqdm显示进度
            with tqdm(total=len(keys), desc="并行查找零值键", unit="key") as pbar:
                for future in as_completed(futures):
                    future.result()  # 确保异常被捕获
                    pbar.update(1)
        
        return zero_keys

# ============================================================================
# 范围解析器
# ============================================================================

class RangeParser:
    """值范围解析器，支持多维张量"""
    
    @staticmethod
    def parse_range(range_str: str, shape: tuple) -> Dict[str, Any]:
        """
        解析范围字符串，支持多种格式
        
        格式示例:
          - "5"              # 显示前5个值
          - "2:10"           # 显示索引2到9
          - "0:100:10"       # 显示0到99，步长为10
          - "first:5"        # 显示前5个
          - "last:5"         # 显示最后5个
          - "center:5"       # 显示中间5个
          - "sample:10"      # 均匀采样10个
          - "0:5,0:5"        # 二维切片: 行0-4, 列0-4
          - "...,-5:"        # 最后一维的最后5个
          
        返回: {
            'type': 'simple'/'slice'/'sample'/'multi_slice',
            'range': 解析后的范围,
            'description': 描述字符串
        }
        """
        if not range_str:
            return {'type': 'simple', 'range': DEFAULT_VALUE_LIMIT, 'description': f'前{DEFAULT_VALUE_LIMIT}个值'}
        
        # 简单整数格式
        if range_str.isdigit():
            limit = int(range_str)
            return {'type': 'simple', 'range': limit, 'description': f'前{limit}个值'}
        
        # 范围格式: start:end 或 start:end:step
        if ':' in range_str and ',' not in range_str:
            parts = range_str.split(':')
            if len(parts) == 2:
                start_str, end_str = parts
                
                # 处理特殊关键字
                if start_str == 'first':
                    limit = int(end_str) if end_str.isdigit() else DEFAULT_VALUE_LIMIT
                    return {'type': 'simple', 'range': limit, 'description': f'前{limit}个值'}
                elif start_str == 'last':
                    limit = int(end_str) if end_str.isdigit() else DEFAULT_VALUE_LIMIT
                    return {'type': 'last', 'range': limit, 'description': f'最后{limit}个值'}
                elif start_str == 'center':
                    limit = int(end_str) if end_str.isdigit() else DEFAULT_VALUE_LIMIT
                    return {'type': 'center', 'range': limit, 'description': f'中间{limit}个值'}
                elif start_str == 'sample':
                    n_samples = int(end_str) if end_str.isdigit() else 10
                    return {'type': 'sample', 'range': n_samples, 'description': f'采样{n_samples}个值'}
                else:
                    # 数字范围
                    try:
                        start = int(start_str) if start_str else 0
                        end = int(end_str) if end_str else None
                        return {'type': 'slice', 'range': (start, end, 1), 'description': f'范围[{start}:{end}]'}
                    except ValueError:
                        pass
        
        # 多维切片格式: 0:5,0:5
        elif ',' in range_str:
            slices = []
            for slice_str in range_str.split(','):
                if ':' in slice_str:
                    slice_parts = slice_str.split(':')
                    if len(slice_parts) == 2:
                        start = int(slice_parts[0]) if slice_parts[0] else 0
                        end = int(slice_parts[1]) if slice_parts[1] else None
                        slices.append(slice(start, end))
                    elif len(slice_parts) == 3:
                        start = int(slice_parts[0]) if slice_parts[0] else 0
                        end = int(slice_parts[1]) if slice_parts[1] else None
                        step = int(slice_parts[2]) if slice_parts[2] else 1
                        slices.append(slice(start, end, step))
                elif slice_str == '...':
                    slices.append(Ellipsis)
                else:
                    idx = int(slice_str)
                    slices.append(idx)
            
            return {'type': 'multi_slice', 'range': tuple(slices), 'description': f'多维切片{range_str}'}
        
        # 默认返回简单格式
        try:
            limit = int(range_str)
            return {'type': 'simple', 'range': limit, 'description': f'前{limit}个值'}
        except ValueError:
            return {'type': 'simple', 'range': DEFAULT_VALUE_LIMIT, 'description': f'前{DEFAULT_VALUE_LIMIT}个值'}
    
    @staticmethod
    def apply_range_to_tensor(tensor_np: np.ndarray, range_spec: Dict[str, Any]) -> np.ndarray:
        """将范围应用到张量"""
        range_type = range_spec['type']
        
        if range_type == 'simple':
            limit = range_spec['range']
            flat = tensor_np.ravel()
            return flat[:limit]
        
        elif range_type == 'last':
            limit = range_spec['range']
            flat = tensor_np.ravel()
            return flat[-limit:]
        
        elif range_type == 'center':
            limit = range_spec['range']
            flat = tensor_np.ravel()
            mid_start = len(flat) // 2 - limit // 2
            return flat[mid_start:mid_start + limit]
        
        elif range_type == 'sample':
            n_samples = range_spec['range']
            flat = tensor_np.ravel()
            if len(flat) <= n_samples:
                return flat
            indices = np.linspace(0, len(flat) - 1, n_samples, dtype=int)
            return flat[indices]
        
        elif range_type == 'slice':
            start, end, step = range_spec['range']
            flat = tensor_np.ravel()
            return flat[start:end:step]
        
        elif range_type == 'multi_slice':
            slices = range_spec['range']
            try:
                return tensor_np[slices]
            except IndexError:
                # 如果多维切片失败，回退到扁平化
                flat = tensor_np.ravel()
                return flat[:DEFAULT_VALUE_LIMIT]
        
        else:
            flat = tensor_np.ravel()
            return flat[:DEFAULT_VALUE_LIMIT]
    
    @staticmethod
    def format_slice_for_display(tensor_np: np.ndarray, range_spec: Dict[str, Any]) -> str:
        """格式化切片结果用于显示"""
        sliced_data = RangeParser.apply_range_to_tensor(tensor_np, range_spec)
        
        if range_spec['type'] == 'multi_slice':
            # 多维切片保持形状信息
            if sliced_data.ndim <= 2:
                return f"切片({range_spec['description']}):\n{sliced_data}"
            else:
                return f"切片({range_spec['description']}): 形状{sliced_data.shape}，显示扁平化值:\n{sliced_data.ravel()[:DEFAULT_VALUE_LIMIT * 3].tolist()}"
        else:
            # 一维切片
            return f"{range_spec['description']}: {sliced_data.tolist()}"

# ============================================================================
# 键压缩与分组显示
# ============================================================================

class KeyCompressor:
    """键压缩器，用于智能压缩显示大量键"""
    
    @staticmethod
    def compress_keys(keys: List[str], compress_level: int = COMPRESS_LEVEL) -> List[str]:
        """
        压缩键列表，减少重复前缀
        
        压缩级别:
          1: 低 - 简单前缀分组
          2: 中 - 智能分组，显示有代表性的键
          3: 高 - 高度压缩，只显示模式
        """
        if not keys:
            return []
        
        if compress_level == 0:
            return keys
        elif compress_level == 1:
            return KeyCompressor._compress_level1(keys)
        elif compress_level == 2:
            return KeyCompressor._compress_level2(keys)
        else:
            return KeyCompressor._compress_level3(keys)
    
    @staticmethod
    def _compress_level1(keys: List[str]) -> List[str]:
        """低压缩：简单前缀分组"""
        groups = defaultdict(list)
        
        for key in keys:
            # 提取前两部分作为组
            parts = key.split('.')
            if len(parts) >= 2:
                group_key = f"{parts[0]}.{parts[1]}"
            else:
                group_key = parts[0]
            groups[group_key].append(key)
        
        compressed = []
        for group_prefix, group_keys in sorted(groups.items()):
            if len(group_keys) <= 5:
                compressed.extend(group_keys)
            else:
                compressed.append(f"[{group_prefix}.*] ({len(group_keys)}个键)")
                # 显示前几个和后几个
                compressed.extend(group_keys[:2])
                compressed.append(f"  ... 省略 {len(group_keys) - 4} 个键 ...")
                compressed.extend(group_keys[-2:])
        
        return compressed
    
    @staticmethod
    def _compress_level2(keys: List[str]) -> List[str]:
        """中压缩：智能分组，显示有代表性的键"""
        # 按深度分组
        depth_groups = defaultdict(list)
        for key in keys:
            depth = key.count('.')
            depth_groups[depth].append(key)
        
        compressed = []
        for depth, depth_keys in sorted(depth_groups.items()):
            compressed.append(f"--- 深度 {depth} 的键 ({len(depth_keys)}个) ---")
            
            # 对每个深度的键再进行前缀分组
            prefix_groups = defaultdict(list)
            for key in depth_keys:
                parts = key.split('.')
                prefix = '.'.join(parts[:min(3, len(parts))])
                prefix_groups[prefix].append(key)
            
            for prefix, group_keys in sorted(prefix_groups.items()):
                if len(group_keys) <= 3:
                    compressed.extend(group_keys)
                else:
                    compressed.append(f"  {prefix}.*: {len(group_keys)}个键")
                    # 显示第一个、中间一个、最后一个
                    compressed.append(f"    首: {group_keys[0]}")
                    if len(group_keys) > 2:
                        mid_idx = len(group_keys) // 2
                        compressed.append(f"    中: {group_keys[mid_idx]}")
                    compressed.append(f"    尾: {group_keys[-1]}")
        
        return compressed
    
    @staticmethod
    def _compress_level3(keys: List[str]) -> List[str]:
        """高压缩：只显示模式"""
        # 分析键的模式
        patterns = []
        sorted_keys = sorted(keys)
        
        i = 0
        while i < len(sorted_keys):
            current = sorted_keys[i]
            
            # 寻找相同前缀的连续键
            j = i + 1
            while j < len(sorted_keys) and sorted_keys[j].startswith(current.rsplit('.', 1)[0] + '.'):
                j += 1
            
            if j - i > 3:  # 有连续模式
                # 提取模式
                prefix = current.rsplit('.', 1)[0] + '.'
                suffixes = [k[len(prefix):] for k in sorted_keys[i:j]]
                
                # 检查后缀是否连续数字
                try:
                    nums = [int(s) for s in suffixes]
                    if all(nums[k] + 1 == nums[k+1] for k in range(len(nums)-1)):
                        patterns.append(f"{prefix}[{nums[0]}..{nums[-1]}] ({j-i}个键)")
                    else:
                        patterns.append(f"{prefix}{{{suffixes[0]},...,{suffixes[-1]}}} ({j-i}个键)")
                except ValueError:
                    patterns.append(f"{prefix}* ({j-i}个键)")
                
                i = j
            else:
                patterns.append(current)
                i += 1
        
        return patterns[:100]  # 限制输出数量
    
    @staticmethod
    def format_compress_level(keys: List[str], compress_level: int = COMPRESS_LEVEL) -> int:
        """格式化压缩后的键列表"""
        if compress_level < 0:
            if len(keys) <= 50:
                compress_level = 0
            elif 50 < len(keys) <= 100:
                compress_level = 1
            elif 100 < len(keys) <= 200:
                compress_level = 2
            else:
                compress_level = 3
        return compress_level
    
    @staticmethod
    def format_compressed_keys(keys: List[str], compress_level: int = COMPRESS_LEVEL) -> str:
        """格式化压缩后的键列表"""
        compressed = KeyCompressor.compress_keys(keys, compress_level)
        return '\n'.join(compressed)

# ============================================================================
# 数据结构
# ============================================================================

class KeyCache:
    """键缓存"""
    
    def __init__(self):
        self._keys = []
        self._key_set = set()
        self._prefix_index = defaultdict(list)
        self._key_to_index = {}
        self._initialized = False
    
    def build(self, keys: List[str]):
        """构建缓存索引"""
        if self._initialized and len(self._keys) == len(keys):
            return
        
        self._keys = sorted(keys)
        self._key_set = set(keys)
        self._prefix_index.clear()
        self._key_to_index.clear()
        
        for idx, key in enumerate(self._keys):
            self._key_to_index[key] = idx
            parts = key.split('.')
            if len(parts) >= 2:
                prefix = '.'.join(parts[:2])
                self._prefix_index[prefix].append(idx)
        
        self._initialized = True
    
    def contains(self, key: str) -> bool:
        """快速检查键是否存在"""
        return key in self._key_set
    
    def get_keys_by_prefix(self, prefix: str) -> List[str]:
        """通过前缀快速获取键"""
        if prefix in self._prefix_index:
            return [self._keys[idx] for idx in self._prefix_index[prefix]]
        return []
    
    def get_all_keys(self) -> List[str]:
        """获取所有键"""
        return self._keys.copy()
    
    def binary_search(self, pattern: str) -> List[str]:
        """二分查找匹配前缀的键"""
        if not pattern:
            return []
        
        import bisect
        start = bisect.bisect_left(self._keys, pattern)
        
        result = []
        for i in range(start, min(start + 1000, len(self._keys))):
            if self._keys[i].startswith(pattern):
                result.append(self._keys[i])
            elif not self._keys[i].startswith(pattern[:min(len(pattern), len(self._keys[i]))]):
                break
        return result

# ============================================================================
# 高性能工具类
# ============================================================================

class FileValidator:
    """文件验证工具"""
    
    _file_cache = CacheSystem(maxsize=100)
    
    @staticmethod
    def validate_file_path(file_path: str) -> Path:
        """验证文件路径，使用缓存"""
        path = Path(file_path)
        cache_key = str(path.absolute())
        
        cached_result = FileValidator._file_cache.get(cache_key)
        if cached_result is not None:
            return cached_result
        
        if not path.exists():
            raise FileNotFoundError(f"文件 '{file_path}' 不存在")
        
        if not path.is_file():
            raise ValueError(f"'{file_path}' 不是文件")
        
        if path.suffix != '.safetensors':
            print(f"警告: 文件扩展名不是 '.safetensors'，但将继续尝试读取")
        
        FileValidator._file_cache.set(cache_key, path)
        return path

class TensorConverter:
    """张量转换工具"""
    
    _conversion_cache = CacheSystem(maxsize=2048)
    
    @staticmethod
    def to_numpy(tensor) -> np.ndarray:
        """张量转换"""
        cache_key = (id(tensor), getattr(tensor, 'dtype', None), 
                    getattr(tensor, 'shape', None))
        
        cached = TensorConverter._conversion_cache.get(cache_key)
        if cached is not None:
            return cached
        
        try:
            if hasattr(tensor, 'numpy'):
                if tensor.dtype in [torch.bfloat16, torch.float16]:
                    result = tensor.float().numpy()
                else:
                    result = tensor.numpy()
            elif hasattr(tensor, 'dtype'):
                if tensor.dtype in [np.float16]:
                    result = tensor.astype(np.float32)
                else:
                    result = tensor
            else:
                result = np.array(tensor, dtype=np.float32)
            
            TensorConverter._conversion_cache.set(cache_key, result)
            return result
            
        except Exception as e:
            print(f"警告: 转换张量到numpy时出错: {e}")
            return np.array([])
    
    @staticmethod
    def clear_cache():
        """清空转换缓存"""
        TensorConverter._conversion_cache.clear()
    
    @staticmethod
    def get_dtype_size(dtype_str: str) -> int:
        """获取数据类型的字节大小"""
        dtype_lower = dtype_str.lower()
        
        if 'float16' in dtype_lower or 'bfloat16' in dtype_lower:
            return 2
        elif 'float32' in dtype_lower:
            return 4
        elif 'float64' in dtype_lower or 'double' in dtype_lower:
            return 8
        elif 'int8' in dtype_lower or 'uint8' in dtype_lower or 'bool' in dtype_lower:
            return 1
        elif 'int16' in dtype_lower or 'uint16' in dtype_lower:
            return 2
        elif 'int32' in dtype_lower or 'uint32' in dtype_lower:
            return 4
        elif 'int64' in dtype_lower or 'uint64' in dtype_lower:
            return 8
        
        return 4

class TensorStatistics:
    """张量统计计算"""
    
    _stat_cache = CacheSystem(maxsize=1024)
    
    @staticmethod
    def calculate(tensor, deterministic: bool = False) -> Dict[str, Any]:
        """
        统计计算
        
        参数:
            tensor: 输入张量
            deterministic: 是否使用确定性算法（避免随机抽样）
        """
        cache_key = (id(tensor), getattr(tensor, 'dtype', None), 
                    getattr(tensor, 'shape', None), deterministic)
        
        cached = TensorStatistics._stat_cache.get(cache_key)
        if cached is not None:
            return cached
        
        tensor_np = TensorConverter.to_numpy(tensor)
        
        if tensor_np.size == 0:
            stats = TensorStatistics._create_empty_stats(tensor)
            TensorStatistics._stat_cache.set(cache_key, stats)
            return stats
        
        try:
            if deterministic:
                stats = TensorStatistics._calculate_deterministic(tensor, tensor_np)
            else:
                if tensor_np.size < 1000000:
                    stats = TensorStatistics._calculate_small(tensor, tensor_np)
                else:
                    stats = TensorStatistics._calculate_large(tensor, tensor_np)
            
            TensorStatistics._stat_cache.set(cache_key, stats)
            return stats
            
        except Exception as e:
            print(f"警告: 计算统计信息时出错: {e}")
            stats = TensorStatistics._create_error_stats(tensor)
            TensorStatistics._stat_cache.set(cache_key, stats)
            return stats
    
    @staticmethod
    def _calculate_small(tensor, tensor_np: np.ndarray) -> Dict[str, Any]:
        """计算小张量统计"""
        shape = tensor.shape
        dtype_str = str(tensor.dtype)
        
        min_val = float(np.min(tensor_np))
        max_val = float(np.max(tensor_np))
        mean_val = float(np.mean(tensor_np))
        std_val = float(np.std(tensor_np))
        
        element_size = TensorConverter.get_dtype_size(dtype_str)
        total_memory_mb = (tensor_np.size * element_size) / (1024 * 1024)
        
        return {
            'shape': shape,
            'dtype': dtype_str,
            'size': tensor_np.size,
            'min': min_val,
            'max': max_val,
            'mean': mean_val,
            'std': std_val,
            'total_memory_mb': total_memory_mb
        }
    
    @staticmethod
    def _calculate_large(tensor, tensor_np: np.ndarray) -> Dict[str, Any]:
        """计算大张量统计（使用随机抽样）"""
        shape = tensor.shape
        dtype_str = str(tensor.dtype)
        
        flat = tensor_np.ravel()
        sample_size = min(10000, len(flat))
        
        if len(flat) > sample_size:
            # 使用固定种子的随机抽样，确保结果可重现
            rng = np.random.RandomState(42)  # 固定种子
            sample_idx = rng.choice(len(flat), sample_size, replace=False)
            sample = flat[sample_idx]
        else:
            sample = flat
        
        min_val = float(np.min(sample))
        max_val = float(np.max(sample))
        mean_val = float(np.mean(sample))
        std_val = float(np.std(sample))
        
        element_size = TensorConverter.get_dtype_size(dtype_str)
        total_memory_mb = (tensor_np.size * element_size) / (1024 * 1024)
        
        return {
            'shape': shape,
            'dtype': dtype_str,
            'size': tensor_np.size,
            'min': min_val,
            'max': max_val,
            'mean': mean_val,
            'std': std_val,
            'total_memory_mb': total_memory_mb,
            '_note': f'基于{sample_size}个样本的抽样统计'
        }
    
    @staticmethod
    def _calculate_deterministic(tensor, tensor_np: np.ndarray) -> Dict[str, Any]:
        """计算确定性统计（避免随机抽样）"""
        shape = tensor.shape
        dtype_str = str(tensor.dtype)
        
        # 对于大张量，使用分块计算
        if tensor_np.size > 1000000:
            # 分块计算最小值、最大值
            min_val = np.inf
            max_val = -np.inf
            sum_val = 0.0
            sum_sq_val = 0.0
            count = 0
            
            chunk_size = 100000
            for i in range(0, tensor_np.size, chunk_size):
                chunk = tensor_np.flat[i:i+chunk_size]
                chunk_min = np.min(chunk)
                chunk_max = np.max(chunk)
                chunk_sum = np.sum(chunk)
                chunk_sum_sq = np.sum(chunk * chunk)
                chunk_count = len(chunk)
                
                if chunk_min < min_val:
                    min_val = chunk_min
                if chunk_max > max_val:
                    max_val = chunk_max
                
                sum_val += chunk_sum
                sum_sq_val += chunk_sum_sq
                count += chunk_count
            
            mean_val = sum_val / count
            # 使用在线算法计算方差
            variance = (sum_sq_val / count) - (mean_val * mean_val)
            std_val = np.sqrt(variance) if variance > 0 else 0.0
        else:
            # 小张量直接计算
            min_val = float(np.min(tensor_np))
            max_val = float(np.max(tensor_np))
            mean_val = float(np.mean(tensor_np))
            std_val = float(np.std(tensor_np))
        
        element_size = TensorConverter.get_dtype_size(dtype_str)
        total_memory_mb = (tensor_np.size * element_size) / (1024 * 1024)
        
        return {
            'shape': shape,
            'dtype': dtype_str,
            'size': tensor_np.size,
            'min': min_val,
            'max': max_val,
            'mean': mean_val,
            'std': std_val,
            'total_memory_mb': total_memory_mb
        }
    
    @staticmethod
    def _create_empty_stats(tensor) -> Dict[str, Any]:
        return {
            'shape': tensor.shape if hasattr(tensor, 'shape') else 'unknown',
            'dtype': str(tensor.dtype) if hasattr(tensor, 'dtype') else 'unknown',
            'size': 0,
            'min': 0.0, 'max': 0.0, 'mean': 0.0, 'std': 0.0,
            'total_memory_mb': 0.0
        }
    
    @staticmethod
    def _create_error_stats(tensor) -> Dict[str, Any]:
        return {
            'shape': tensor.shape if hasattr(tensor, 'shape') else 'unknown',
            'dtype': str(tensor.dtype) if hasattr(tensor, 'dtype') else 'unknown',
            'size': 'unknown',
            'min': 'N/A', 'max': 'N/A', 'mean': 'N/A', 'std': 'N/A',
            'total_memory_mb': 'N/A'
        }
    
    @staticmethod
    def format_statistics(stats: Dict[str, Any]) -> str:
        """格式化统计信息为字符串"""
        lines = []
        lines.append(f"数据类型: {stats['dtype']}")
        
        if stats.get('total_memory_mb', 'N/A') != 'N/A':
            lines.append(f"内存占用: {stats['total_memory_mb']:.2f} MB")
        
        if stats['min'] != 'N/A':
            lines.append(
                f"数值范围: [{stats['min']:.6f}, {stats['max']:.6f}], "
                f"平均值: {stats['mean']:.6f}, "
                f"标准差: {stats['std']:.6f}"
            )
        
        if '_note' in stats:
            lines.append(f"注: {stats['_note']}")
        
        return '\n'.join(lines)

class KeyMatcher:
    """键匹配工具"""
    
    _pattern_cache = CacheSystem(maxsize=CACHE_SIZE)
    
    @staticmethod
    def compile_pattern(pattern: str) -> Pattern[str]:
        """编译模式，支持缓存"""
        cached = KeyMatcher._pattern_cache.get(pattern)
        if cached is not None:
            return cached
        
        compiled = re.compile(fnmatch.translate(pattern))
        KeyMatcher._pattern_cache.set(pattern, compiled)
        return compiled
    
    @staticmethod
    def match(pattern: str, all_keys: List[str], exact_match: bool = False) -> List[str]:
        """匹配函数"""
        if not all_keys:
            return []
        
        if exact_match:
            return KeyMatcher._exact_match_(pattern, all_keys)
        
        if not KeyMatcher._has_wildcard(pattern):
            return KeyMatcher._substring_match_(pattern, all_keys)
        
        return KeyMatcher._wildcard_match_(pattern, all_keys)
    
    @staticmethod
    def match_many(patterns: List[str], all_keys: List[str], exact_match: bool = False) -> List[str]:
        """批量匹配多个模式"""
        if not patterns or not all_keys:
            return []
        
        matched = set()
        for pattern in patterns:
            matched.update(KeyMatcher.match(pattern, all_keys, exact_match))
        
        return sorted(matched)
    
    @staticmethod
    def _exact_match_(pattern: str, all_keys: List[str]) -> List[str]:
        """精确匹配"""
        key_set = set(all_keys)
        return [pattern] if pattern in key_set else []
    
    @staticmethod
    def _substring_match_(pattern: str, all_keys: List[str]) -> List[str]:
        """子字符串匹配"""
        return [key for key in all_keys if pattern in key]
    
    @staticmethod
    def _wildcard_match_(pattern: str, all_keys: List[str]) -> List[str]:
        """通配符匹配"""
        try:
            regex = KeyMatcher.compile_pattern(pattern)
            return list(filter(regex.match, all_keys))
        except re.error:
            return [key for key in all_keys if fnmatch.fnmatch(key, pattern)]
    
    @staticmethod
    def _has_wildcard(pattern: str) -> bool:
        """检查是否包含通配符"""
        return '*' in pattern or '?' in pattern or '[' in pattern
```