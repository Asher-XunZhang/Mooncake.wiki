```bash
get_git_repo_name() {
    local input_path="${1:-.}"  # 获取输入路径，默认为当前目录
    local target_dir            # 存储目标目录路径
    
    # 检查路径是否存在
    if [ ! -e "$input_path" ]; then
        echo "Error: The path '$input_path' does not exist." >&2
        return 1
    fi
    
    # 确定目标目录
    if [ -d "$input_path" ]; then
        # 如果是目录，直接使用
        target_dir="$input_path"
    else
        # 如果是文件，获取其所在目录
        target_dir=$(dirname "$input_path")
    fi
    
    # 获取Git根目录
    local git_root
    git_root=$(git -C "$target_dir" rev-parse --show-toplevel 2>/dev/null)
    
    # 检查Git命令是否成功
    if [ $? -ne 0 ]; then
        echo "Error: The path '$input_path' is not within a git repository." >&2
        return 1
    fi
    
    # 提取并返回仓库名称
    basename "$git_root"
}
```