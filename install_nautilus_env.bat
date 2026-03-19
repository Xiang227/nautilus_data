@echo off
REM Nautilus Trader High-Precision 环境配置脚本

echo ===== 安装 Rust 编译工具 =====
conda install -c conda-forge rust
echo.

REM 设置高精环境变量
set NAUTILUS_PYO3_HIGH_PRECISION=1
echo 已设置 NAUTILUS_PYO3_HIGH_PRECISION=1
echo.

echo ===== 创建 conda 环境 =====
call conda create -n nautilus_hp python=3.11 -y
echo.

echo ===== 激活环境 =====
call conda activate nautilus_hp
echo.

echo ===== 安装依赖 =====
pip install -r requirements.txt --no-binary :all:
echo.

echo ===== 验证安装 =====
python -c "import nautilus_trader; print('安装成功')"
echo.

pause
