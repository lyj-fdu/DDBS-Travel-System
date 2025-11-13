# 如果有clash代理
# ip route | grep default # Windows 查看 {ip}，如192.168.64.1
# export http_proxy="http://{ip}:7890"
# export https_proxy="http://{ip}:7890"

conda create -n ddbs2025 python=3.11 -y # 删除：conda env remove --name ddbs2025
conda activate ddbs2025
pip install requests fastapi uvicorn jinja2 dotenv

# 提交
zip -r 林琰钧.zip docs src run tests .env README.md
