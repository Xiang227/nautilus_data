'''
2025-09-24 @ TANTRA CopyRights
1 实现对DW数仓的历史数据获取及转换为Nautilus Trader格式
2 实现的数据格式为：分钟bar数据(目前仅支持1分钟，日线)，L1 tick数据（未来支持）
3 DW文档存放地为python子包tantra（适配器）下
4 解决增加数据增量问题
5 增加股池
2025-11-25
1 下载数据与整理数据功能分开
'''

# import 
import os
import shutil
from decimal import Decimal
from pathlib import Path
from tqdm import tqdm
from datetime import datetime, timedelta
import time 
import pandas as pd
from collections import OrderedDict
import multiprocessing

from nautilus_trader.backtest.node import BacktestDataConfig
from nautilus_trader.backtest.node import BacktestEngineConfig
from nautilus_trader.backtest.node import BacktestNode
from nautilus_trader.backtest.node import BacktestRunConfig
from nautilus_trader.backtest.node import BacktestVenueConfig
from nautilus_trader.config import ImportableStrategyConfig
from nautilus_trader.core.datetime import dt_to_unix_nanos
from nautilus_trader.model import QuoteTick

from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.test_kit.providers import CSVTickDataLoader, CSVBarDataLoader
from nautilus_trader.test_kit.providers import TestInstrumentProvider
from nautilus_trader.persistence.catalog import ParquetDataCatalog
from nautilus_trader.persistence.wranglers import QuoteTickDataWrangler,BarDataWrangler
from nautilus_trader.persistence.wranglers_v2 import QuoteTickDataWranglerV2, BarDataWranglerV2
# from nautilus_trader.adapters.tantra.dw.dw import DW
from adapters.tantra.dw.dw import DW
from nautilus_trader.model import Bar, QuoteTick

from nautilus_trader.model.enums import PriceType, AggregationSource, BarAggregation
from nautilus_trader.model.data import Bar, BarType
from nautilus_trader.model.data import BarSpecification

# import self-wrangler
# from adapters.tantra.wrangler.TantraBarDataWrangler import TantraBarDataWrangler
from adapters.tantra.wrangler.TantraInstrumentProvider import TantraInstrumentProvider
# from nautilus_trader.adapters.tantra.wrangler.TickDataWrangler import TickDataWrangler

# 初始化数仓
dw = DW()

'''辅助函数'''
# 判断文件是否是最新
def jude_file_newest(file):
    curr_date = datetime.now().strftime("%Y-%m-%d")
    if Path(file).exists():
        modify_time = datetime.fromtimestamp(os.path.getmtime(file)).strftime("%Y-%m-%d")
        if modify_time == curr_date:
            return True
        else:
            return False
    else:
        return False
'''辅助函数 end'''

'''交易日期'''
# 交易日期，用于对齐数据
def load_trading_dates(download_path:str = None):
    # 路径判断
    if download_path is None:
        download_path = Path.cwd() / "download/base"
    if not download_path.exists():            
            download_path.mkdir(parents=True, exist_ok=True)
    # 判断是否最新数据，若是则跳过
    if jude_file_newest(download_path / "calendar.csv"):
        return
    # --
    curr_date = datetime.now().strftime("%Y-%m-%d")
    csv_file = download_path / "calendar.csv"
    if Path(csv_file).exists():
        csv_path = Path(csv_file)
        modify_time = datetime.fromtimestamp(csv_path.stat().st_mtime).strftime("%Y-%m-%d")
        if modify_time == curr_date:
            return
    # 下载数据并保存
    calendar_df = dw.redis_get_base(f"calendar")
    calendar_df.columns = ['trading_date']
    calendar_df.to_csv(
        download_path / "calendar.csv",         
        encoding="utf-8-sig", 
        sep=",",               # 分隔符（若数据含逗号，可改为|、\t等）
        index=False,           # 关闭索引列写入（避免多出一列无意义的数字）
        lineterminator="\n",  # 统一换行符（避免跨平台格式问题）
        chunksize=10000        # 大文件分块写入（避免内存溢出，按需调整）
    )
'''交易日期 end'''

'''获取标的类别'''
# 根据tr_code判断标的属于：股、债、基、指中的哪一类，据此指定数据精度
def get_tr_code_type(tr_code: str = None):
    if tr_code is None:
        return None
    
    type = None
    code, market = tr_code.split(".")
    num = int(code)
    if market == "SH":
        if num >= 1 and num <= 999:
            type = "SH_IDX"
        elif num >= 9000 and num <= 199999:
            type = "SH_BOND"
        elif num >= 500000 and num <= 599999:
            type = "SH_FUND"
        elif num >= 600000 and num <= 900999:
            type = "SH_STK"
    elif market == "SZ":
        if num >= 1 and num <= 4999:
            type = "SZ_STK"
        elif num >= 100000 and num <= 140999:
            type = "SZ_BOND"
        elif num >= 150000 and num <= 184999:
            type = "SZ_FUND"
        elif num >= 200000 and num <= 209999:
            type = "SZ_STK"
        elif num >= 300000 and num <= 309999:
            type = "SZ_STK"
        elif num >= 395000 and num <= 999999:
            type = "SZ_IDX"
    else:
        type = "UNKNOWN"

    return type
'''获取标的类别 end'''

'''min01 download'''
def _process_load_single_min01_bar_data(args):
    """下载单个标的的1分钟bar数据，用于多进程
    
    Args:
        args: 元组 (tr_code, start_date, end_date, download_path, record_info)
    """
    tr_code, start_date, end_date, download_path, record_info = args
    try:
        # 初始化每个进程的DW实例
        _dw = DW()
        
        _start_date = start_date
        # 判断是否最近更新过，若更新过则跳过
        csv_file = f"{download_path}/{tr_code}.csv"
        if jude_file_newest(csv_file):
            return {"status": "skipped", "tr_code": tr_code, "reason": "already up to date"}
        
        # 获取该标的的记录信息
        loc_list = record_info[record_info["tr_code"] == tr_code].index.tolist()
        min01_df = pd.DataFrame()
        
        if Path(csv_file).exists():
            min01_df = pd.read_csv(
                filepath_or_buffer=csv_file,
                header=0,
                names=["tr_code", "time", "open", "high", "low", "close", "volume", "amount"],
                encoding="utf-8-sig",
                sep=","
            )
        
        if len(loc_list) > 0:
            _start_date = record_info.loc[loc_list[0], "end_date"]
        
        # 最新数据重新获取
        if min01_df is not None and min01_df.shape[0] > 0:
            min01_df = min01_df[min01_df["time"] < _start_date]
        
        months = _get_month_start_end(_start_date, end_date)
        
        # 按月下载
        for month in months:
            append_df = _dw.api_get_history_min01(tr_code, month['start_date'], month['end_date'])
            min01_df = pd.concat([min01_df, append_df])
        
        # 全量保存
        if min01_df is not None and min01_df.shape[0] > 0:
            # 去重，排序
            min01_df = min01_df.drop_duplicates(subset=["time"])
            min01_df = min01_df.sort_values(by="time")
            min01_df.to_csv(
                csv_file,
                encoding="utf-8-sig",
                sep=",",
                index=False,
                lineterminator="\n",
                chunksize=10000
            )
        
        return {
            "status": "processed",
            "tr_code": tr_code,
            "start_date": _start_date,
            "end_date": end_date,
            "data_rows": len(min01_df) if min01_df is not None else 0
        }
    except Exception as e:
        return {"status": "error", "tr_code": tr_code, "reason": str(e)}

# 下载1分钟bar数据，第一次为全量更新，后续为增量更新
def load_bar_data_min01(
        type_list:list = None, 
        start_date:str = None,
        end_date:str = None,
        download_path:str = None,
    ):
    
    # type_list判断
    if type_list is None:
        return None
    
    # 时间判断，默认从2020-01-01开始
    if start_date is None:
        start_date = "2022-01-01"    
    if end_date is None:
        end_date = datetime.now().strftime("%Y-%m-%d")

    # 数据路径判断
    if download_path is None:
        download_path = Path.cwd() / "download/raw_min01"

    # 判断路径是否存在，不存在则创建，保留历史数据，不删除
    if not download_path.exists():            
        download_path.mkdir(parents=True, exist_ok=True)
    
    # 读取日期记录文件
    record_df = pd.DataFrame(columns=["tr_code", "start_date", "end_date"])
    record_path = f"{download_path}/record.csv"
    if Path(record_path).exists():
        record_df = pd.read_csv(
            filepath_or_buffer=record_path,
            encoding="utf-8-sig",
            sep=","
        )

    # 获取标的名称
    tr_code_list = []
    for type in type_list:
        tr_code_list.extend(_get_tr_codes(type))

    # 准备多进程参数
    time_start = time.time()
    num_processes = min(multiprocessing.cpu_count(), len(tr_code_list))
    print(f"使用 {num_processes} 个进程下载 {len(tr_code_list)} 个标的的分钟数据...")    
    # 使用多进程池下载    
    args_list = [(tr_code, start_date, end_date, str(download_path), record_df.copy()) for tr_code in tr_code_list]
    with multiprocessing.Pool(processes=num_processes) as pool:
        results = list(tqdm(
            pool.imap(_process_load_single_min01_bar_data, args_list),
            total=len(tr_code_list),
            desc=f"总体[min01]Bar下载进度",
            unit="",
            leave=False
        ))
    
    # 处理结果并更新记录文件
    for result in results:
        if result["status"] == "processed":
            tr_code = result["tr_code"]
            _start_date = result["start_date"]
            _end_date = result["end_date"]
            
            # 更新记录
            loc_list = record_df.index[record_df["tr_code"] == tr_code].to_list()
            if len(loc_list) > 0:
                record_df.loc[loc_list[0], "end_date"] = _end_date
            else:
                record_df = record_df._append({
                    "tr_code": tr_code,
                    "start_date": _start_date,
                    "end_date": _end_date
                }, ignore_index=True)
    
    # 保存记录文件
    record_df = record_df.sort_values(by='tr_code')
    record_df.to_csv(
        record_path,
        encoding="utf-8-sig",
        sep=",",
        index=False,
        lineterminator="\n",
        chunksize=10000
    )
    
    # 统计结果
    processed = [r for r in results if r["status"] == "processed"]
    skipped = [r for r in results if r["status"] == "skipped"]
    errors = [r for r in results if r["status"] == "error"]
    
    print(f"下载完成: 成功 {len(processed)} 个, 跳过 {len(skipped)} 个, 错误 {len(errors)} 个, 耗时:{(time.time() - time_start):0.2f}s")
    
    # 打印错误信息
    if errors:
        print("\n错误详情:")
        for error in errors[:10]:
            print(f"  {error['tr_code']}: {error['reason']}")
        if len(errors) > 10:
            print(f"  ... 还有 {len(errors) - 10} 个错误")
'''min01 download end'''


'''min01 wrangler'''
def _process_wrangler_signal_bar_data_min01(args):
    """处理单个CSV文件的辅助函数，用于多进程
    
    Args:
        args: 元组 (csvfile, download_path, catalog_path, venue_name)
    """
    csvfile, download_path, catalog_path, venue_name = args
    try:
        # 跳过记录
        if "record.csv" in str(csvfile):
            return f"Skipped: record.csv"

        # 判断是否最新数据，若是则跳过
        instrument = str(csvfile).split(chr(92))[-1][:-4]  # 使用chr(92)代替反斜杠
        if jude_file_newest(f"{catalog_path}/data/bar/{instrument}.VA-1-MINUTE-LAST-EXTERNAL"):
            return f"Skipped: {instrument} (already up to date)"
        else:
            try:
                # 若存在，删除已有（旧）
                shutil.rmtree(f"{catalog_path}/data/bar/{instrument}.VA-1-MINUTE-LAST-EXTERNAL")
                shutil.rmtree(f"{catalog_path}/data/equity/{instrument}.VA")
            except:
                pass
        
        dtype_dict = {
            "open": float,
            "high": float,
            "low": float,
            "close": float,
            "volume": float,
            "amount": float,
        }
        df = pd.read_csv(
            filepath_or_buffer=csvfile,                                                     # Input CSV file                    
            header=0,                                                                       # 1st row in CSV files                    
            names=["tr_code", "time", "open", "high", "low", "close", "volume", "amount"],  # Specify names to individual columns
            usecols=["time", "open", "high", "low", "close", "volume"],                     # Read only these columns from CSV file into dataframe
            parse_dates=["time"],                                                           # Specify columns containing date/time
            date_format="%Y-%m-%d %H:%M:%S",                                                  # Format for parsing datetime
            encoding="utf-8-sig",
            sep=",",
            dtype=dtype_dict
        )
        # 判断是否为空
        if df is None or df.shape[0] == 0:
            return f"Skipped: {instrument} (empty data)"
        
        # 将列转换为带UTC时区的索引
        df["time"] = pd.to_datetime(df["time"], utc=True)  # 直接指定为UTC
        df = df.set_index("time")  # 设置为索引
        df.sort_index()    
        
        # 数据整理器            
        s_type = get_tr_code_type(instrument)    
        if "STK" in s_type:
            instrument_id = TantraInstrumentProvider.equity_stk(symbol=instrument, venue=venue_name)
        elif "BOND" in s_type:
            instrument_id = TantraInstrumentProvider.equity_bond(symbol=instrument, venue=venue_name)
        elif "FUND" in s_type:
            instrument_id = TantraInstrumentProvider.equity_fund(symbol=instrument, venue=venue_name)
        elif "IDX" in s_type:
            instrument_id = TantraInstrumentProvider.equity_idx(symbol=instrument, venue=venue_name)
        
        wrangler = BarDataWrangler(
            bar_type=BarType(
                instrument_id=instrument_id.id,
                bar_spec=BarSpecification(1, BarAggregation.MINUTE, PriceType.LAST),
            ),
            instrument=instrument_id
        )
        
        # 数据合规检查            
        df = df.fillna(0)
        df['high'] = df.apply(lambda x: max(max(x['high'],x['low']), max(x['open'], x['close'])), axis=1)
        df['low'] = df.apply(lambda x: min(min(x['high'], x['low']), min(x['open'], x['close'])), axis=1)
        
        # DataFrame->NautilusBar
        nautilus_bars = wrangler.process(df)
        if len(nautilus_bars) <= 0:
            return f"Skipped: {instrument} (no valid bars)"
        
        # 保存parquet                
        catalog = ParquetDataCatalog(catalog_path)
        catalog.write_data([instrument_id])
        catalog.write_data(nautilus_bars)                
        
        return f"Processed: {instrument}"
    except Exception as e:
        return f"Error: {str(csvfile).split(chr(92))[-1]} - {str(e)}"

def wrangler_bar_data_min01(
        download_path:str = None,
        catalog_path:str = None,
        venue_name:str = None
    ):

    # 数据路径判断
    if download_path is None:
        download_path = Path.cwd() / "download/adj_min01"
    if catalog_path is None:
        catalog_path = Path.cwd() / "catalog/min01"

    # 回测交易场所，默认指定为SIM
    if venue_name is None:
        venue_name = "VA"

    # # 读取数据并使用wrangler转换为parquet
    # if catalog_path.exists():
    #     shutil.rmtree(catalog_path, ignore_errors=True)
    # catalog_path.mkdir(parents=True, exist_ok=True)

    """整理为Nautilus Trader Parquet格式"""
    csvfile_list = list(Path(download_path).expanduser().iterdir())        
    csvfile_list = [f for f in csvfile_list if "record.csv" not in str(f)] # 过滤掉record.csv文件    
    if len(csvfile_list) == 0:
        print("没有找到需要处理的CSV文件")
        return
    
    # 准备多进程参数
    time_start = time.time()
    num_processes = min(multiprocessing.cpu_count(), len(csvfile_list))
    print(f"使用 {num_processes} 个进程处理 {len(csvfile_list)} 个文件...")    
    # 使用多进程池处理
    args_list = [(csvfile, str(download_path), str(catalog_path), venue_name) for csvfile in csvfile_list]
    with multiprocessing.Pool(processes=num_processes) as pool:
        results = list(tqdm(
            pool.imap(_process_wrangler_signal_bar_data_min01, args_list),
            total=len(csvfile_list),
            desc=f"整理分钟数据 (多进程)",
            unit="",
            leave=False
        ))
    
    # 统计处理结果
    processed = [r for r in results if r.startswith("Processed:")]
    skipped = [r for r in results if r.startswith("Skipped:")]
    errors = [r for r in results if r.startswith("Error:")]
    
    print(f"处理完成: 成功 {len(processed)} 个, 跳过 {len(skipped)} 个, 错误 {len(errors)} 个, 耗时:{(time.time() - time_start):0.2f}s")
    
    # 打印错误信息
    if errors:
        print("\n错误详情:")
        for error in errors[:10]:  # 只显示前10个错误
            print(f"  {error}")
        if len(errors) > 10:
            print(f"  ... 还有 {len(errors) - 10} 个错误") 
'''min01 wrangler end'''

'''day01 load'''
def _process_load_single_day01_bar_data(args):
    """下载单个标的的日线bar数据，用于多进程
    
    Args:
        args: 元组 (tr_code, download_path)
    """
    tr_code, download_path = args
    try:
        # 初始化每个进程的DW实例
        _dw = DW()
        
        # 判断是否最新数据，若是则跳过
        csv_file = f"{download_path}/{tr_code}.csv"
        if jude_file_newest(csv_file):
            return {"status": "skipped", "tr_code": tr_code, "reason": "already up to date"}
        
        # 下载日线数据
        day01_df = _dw.redis_get_day01(tr_code)
        
        # 保存数据
        if day01_df is not None and day01_df.shape[0] > 0:
            day01_df.to_csv(
                csv_file,
                encoding="utf-8-sig",
                sep=",",
                index=False,
                lineterminator="\n",
                chunksize=10000
            )
            return {
                "status": "processed",
                "tr_code": tr_code,
                "data_rows": len(day01_df)
            }
        else:
            return {
                "status": "skipped",
                "tr_code": tr_code,
                "reason": "no data"
            }
    except Exception as e:
        return {"status": "error", "tr_code": tr_code, "reason": str(e)}

# 日线数据下载比较快，全量下载
def load_bar_data_day01(
        type_list:list = None,
        download_path:str = None,
    ):
    
    # 处理类型判断
    if type_list is None:
        return
    
    # 路径判断
    if download_path is None:
        download_path = Path.cwd() / "download/raw_day01"

    time_start = time.time()

    # 获取指数代码列表
    tr_code_list = []
    for type in type_list:
        tr_code_list.extend(_get_tr_codes(type))
    
    # 准备多进程参数
    num_processes = min(multiprocessing.cpu_count(), len(tr_code_list))
    print(f"使用 {num_processes} 个进程下载 {len(tr_code_list)} 个标的的日线数据...")
    
    # 使用多进程池下载
    args_list = [(tr_code, str(download_path)) for tr_code in tr_code_list]
    with multiprocessing.Pool(processes=num_processes) as pool:
        results = list(tqdm(
            pool.imap(_process_load_single_day01_bar_data, args_list),
            total=len(tr_code_list),
            desc=f"下载日线数据",
            unit="",
            leave=False
        ))
    
    # 统计结果
    processed = [r for r in results if r["status"] == "processed"]
    skipped = [r for r in results if r["status"] == "skipped"]
    errors = [r for r in results if r["status"] == "error"]
    
    print(f"日线数据下载完成！数量:{len(tr_code_list)}, 成功 {len(processed)} 个, 跳过 {len(skipped)} 个, 错误 {len(errors)} 个, 耗时:{(time.time() - time_start):0.2f}s")
    
    # 打印错误信息
    if errors:
        print("\n错误详情:")
        for error in errors[:10]:
            print(f"  {error['tr_code']}: {error['reason']}")
        if len(errors) > 10:
            print(f"  ... 还有 {len(errors) - 10} 个错误")    
'''day01 load end'''


'''check data'''
def _process_check_single_data(args):
    """处理单个CSV文件的辅助函数，用于多进程
    
    Args:
        args: 元组 (csv_file, dtype_dict)
    """
    csv_file, dtype_dict = args
    try:       
        raw_df = pd.read_csv(
            filepath_or_buffer=csv_file,
            header=0,
            names=["tr_code", "time", "open", "high", "low", "close", "volume", "amount"],
            encoding="utf-8-sig",
            sep=",",
            dtype=dtype_dict
        )
        return f"验证通过: {csv_file}"
    except Exception as e:
        return f"验证不通过: {csv_file} - {str(e)}"

def check_raw_data_min01(check_path:str = None):
    # 针对1分钟原始数据进行数据检查，包括格式等，以能读取为准
    # 数据路径判断
    if check_path is None:
        check_path = Path.cwd() / "download/raw_min01"
    
    csvfile_list = list(Path(check_path).expanduser().iterdir())        
    csvfile_list = [f for f in csvfile_list if "record.csv" not in str(f)] # 过滤掉record.csv文件    
    if len(csvfile_list) == 0:
        print("没有找到需要处理的CSV文件")
        return False
    
    # 读取日期记录文件
    dtype_dict = {
        "tr_code": str,
        "time": str,
        "open": float,
        "high": float,
        "low": float,
        "close": float,
        "volume": float,
        "amount": float,
    }
    
    # 准备多进程参数
    time_start = time.time()
    num_processes = min(multiprocessing.cpu_count(), len(csvfile_list))
    print(f"使用 {num_processes} 个进程检查 {len(csvfile_list)} 个文件...")
    
    # 使用多进程池处理
    args_list = [(csvfile, dtype_dict) for csvfile in csvfile_list]
    with multiprocessing.Pool(processes=num_processes) as pool:
        results = list(tqdm(
            pool.imap(_process_check_single_data, args_list),
            total=len(csvfile_list),
            desc=f"检查数据文件",
            unit="",
            leave=False
        ))
    
    # 统计处理结果
    passed = [r for r in results if "验证通过" in r]
    failed = [r for r in results if "验证不通过" in r]
    
    print(f"数据检查完成: 验证通过 {len(passed)} 个, 验证不通过 {len(failed)} 个, 耗时:{(time.time() - time_start):0.2f}s")
    
    # 打印验证不通过的文件
    if failed:
        print("\n验证不通过的文件:")
        for error in failed[:10]:
            print(f"  {error}")
        if len(failed) > 10:
            print(f"  ... 还有 {len(failed) - 10} 个文件")
    
    return len(failed) == 0

def check_raw_data_day01(check_path:str = None):
    # 针对1分钟原始数据进行数据检查，包括格式等，以能读取为准
    # 数据路径判断
    if check_path is None:
        check_path = Path.cwd() / "download/raw_day01"
    
    csvfile_list = list(Path(check_path).expanduser().iterdir())        
    csvfile_list = [f for f in csvfile_list if "record.csv" not in str(f)] # 过滤掉record.csv文件    
    if len(csvfile_list) == 0:
        print("没有找到需要处理的CSV文件")
        return False
    
    # 读取日期记录文件
    dtype_dict = {
        "tr_code": str,
        "time": str,
        "open": float,
        "high": float,
        "low": float,
        "close": float,
        "volume": float,
        "amount": float,
    }
    
    # 准备多进程参数
    time_start = time.time()
    num_processes = min(multiprocessing.cpu_count(), len(csvfile_list))
    print(f"使用 {num_processes} 个进程检查 {len(csvfile_list)} 个文件...")
    
    # 使用多进程池处理
    args_list = [(csvfile, dtype_dict) for csvfile in csvfile_list]
    with multiprocessing.Pool(processes=num_processes) as pool:
        results = list(tqdm(
            pool.imap(_process_check_single_data, args_list),
            total=len(csvfile_list),
            desc=f"检查数据文件",
            unit="",
            leave=False
        ))
    
    # 统计处理结果
    passed = [r for r in results if "验证通过" in r]
    failed = [r for r in results if "验证不通过" in r]
    
    print(f"数据检查完成: 验证通过 {len(passed)} 个, 验证不通过 {len(failed)} 个, 耗时:{(time.time() - time_start):0.2f}s")
    
    # 打印验证不通过的文件
    if failed:
        print("\n验证不通过的文件:")
        for error in failed[:10]:
            print(f"  {error}")
        if len(failed) > 10:
            print(f"  ... 还有 {len(failed) - 10} 个文件")
    
    return len(failed) == 0

def _process_check_single_parquet_file(args):
    """检查单个parquet文件的完整性
    
    Args:
        args: 元组 (parquet_file,)
    """
    parquet_file = args[0]
    try:
        # 使用pyarrow检查parquet文件
        import pyarrow.parquet as pq
        
        # 尝试打开并读取文件的元数据
        parquet_file_obj = pq.ParquetFile(parquet_file)
        
        # 检查文件是否有效
        metadata = parquet_file_obj.metadata
        row_count = metadata.num_rows
        
        # 尝试读取第一行数据以验证文件完整性
        if row_count > 0:
            table = parquet_file_obj.read_row_group(0)
        
        return {
            "status": "passed",
            "file": str(parquet_file),
            "row_count": row_count
        }
    except Exception as e:
        return {
            "status": "error",
            "file": str(parquet_file),
            "reason": str(e)
        }

def check_parquet_data_min01(check_path:str = None, auto_delete:bool = False):
    """检查parquet数据文件的合法性（是否可读取）
    
    参数:
        check_path: parquet数据目录路径，默认为 catalog/min01
        auto_delete: 是否自动删除损坏的文件，默认为False
    
    返回:
        bool: 所有数据文件都合法返回True，否则返回False
    """
    # 数据路径判断
    if check_path is None:
        check_path = Path.cwd() / "catalog/min01"
    
    catalog_path = Path(check_path)
    
    # 检查目录是否存在
    if not catalog_path.exists():
        print(f"数据目录不存在: {catalog_path}")
        return False
    
    # 递归查找所有parquet文件
    parquet_files = list(catalog_path.rglob("*.parquet"))
    
    if len(parquet_files) == 0:
        print("没有找到任何parquet文件")
        return True  # 空目录也算合法
    
    print(f"找到 {len(parquet_files)} 个parquet文件，开始检查...")
    
    # 准备多进程参数
    num_processes = min(multiprocessing.cpu_count(), len(parquet_files))
    print(f"使用 {num_processes} 个进程检查 {len(parquet_files)} 个文件...")
    
    # 使用多进程池处理
    args_list = [(parquet_file,) for parquet_file in parquet_files]
    with multiprocessing.Pool(processes=num_processes) as pool:
        results = list(tqdm(
            pool.imap(_process_check_single_parquet_file, args_list),
            total=len(parquet_files),
            desc="检查parquet文件",
            unit="个",
            leave=False
        ))
    
    # 统计处理结果
    passed = [r for r in results if r["status"] == "passed"]
    errors = [r for r in results if r["status"] == "error"]
    
    # 计算总的数据行数
    total_rows = sum(r.get("row_count", 0) for r in passed)
    
    print(f"\nParquet数据检查完成:")
    print(f"  - 验证通过: {len(passed)} 个文件 (共 {total_rows} 行数据)")
    print(f"  - 损坏/无效: {len(errors)} 个文件")
    
    # 打印损坏的文件信息
    if errors:
        print("\n损坏或无效的parquet文件:")
        for error in errors[:10]:
            print(f"  {error['file']}")
            print(f"    错误原因: {error['reason'][:100]}...")
        if len(errors) > 10:
            print(f"  ... 还有 {len(errors) - 10} 个损坏文件")
        
        # 如果设置了自动删除
        if auto_delete:
            print("\n开始删除损坏的文件...")
            deleted_count = 0
            for error in errors:
                try:
                    Path(error['file']).unlink()
                    deleted_count += 1
                except Exception as e:
                    print(f"  删除失败 {error['file']}: {e}")
            print(f"成功删除 {deleted_count} 个损坏文件")
    
    # 所有文件都通过检查才算成功
    return len(errors) == 0

def check_parquet_data_day01(check_path:str = None, auto_delete:bool = False):
    """检查parquet数据文件的合法性（是否可读取）
    
    参数:
        check_path: parquet数据目录路径，默认为 catalog/min01
        auto_delete: 是否自动删除损坏的文件，默认为False
    
    返回:
        bool: 所有数据文件都合法返回True，否则返回False
    """
    # 数据路径判断
    if check_path is None:
        check_path = Path.cwd() / "catalog/day01"
    
    catalog_path = Path(check_path)
    
    # 检查目录是否存在
    if not catalog_path.exists():
        print(f"数据目录不存在: {catalog_path}")
        return False
    
    # 递归查找所有parquet文件
    parquet_files = list(catalog_path.rglob("*.parquet"))
    
    if len(parquet_files) == 0:
        print("没有找到任何parquet文件")
        return True  # 空目录也算合法
    
    print(f"找到 {len(parquet_files)} 个parquet文件，开始检查...")
    
    # 准备多进程参数
    num_processes = min(multiprocessing.cpu_count(), len(parquet_files))
    print(f"使用 {num_processes} 个进程检查 {len(parquet_files)} 个文件...")
    
    # 使用多进程池处理
    args_list = [(parquet_file,) for parquet_file in parquet_files]
    with multiprocessing.Pool(processes=num_processes) as pool:
        results = list(tqdm(
            pool.imap(_process_check_single_parquet_file, args_list),
            total=len(parquet_files),
            desc="检查parquet文件",
            unit="个",
            leave=False
        ))
    
    # 统计处理结果
    passed = [r for r in results if r["status"] == "passed"]
    errors = [r for r in results if r["status"] == "error"]
    
    # 计算总的数据行数
    total_rows = sum(r.get("row_count", 0) for r in passed)
    
    print(f"\nParquet数据检查完成:")
    print(f"  - 验证通过: {len(passed)} 个文件 (共 {total_rows} 行数据)")
    print(f"  - 损坏/无效: {len(errors)} 个文件")
    
    # 打印损坏的文件信息
    if errors:
        print("\n损坏或无效的parquet文件:")
        for error in errors[:10]:
            print(f"  {error['file']}")
            print(f"    错误原因: {error['reason'][:100]}...")
        if len(errors) > 10:
            print(f"  ... 还有 {len(errors) - 10} 个损坏文件")
        
        # 如果设置了自动删除
        if auto_delete:
            print("\n开始删除损坏的文件...")
            deleted_count = 0
            for error in errors:
                try:
                    Path(error['file']).unlink()
                    deleted_count += 1
                except Exception as e:
                    print(f"  删除失败 {error['file']}: {e}")
            print(f"成功删除 {deleted_count} 个损坏文件")
    
    # 所有文件都通过检查才算成功
    return len(errors) == 0

'''check data end'''

def wrangler_bar_data_day01(
        download_path:str = None,
        catalog_path:str = None,
        venue_name:str = None
    ):

    # 路径判断
    if download_path is None:
        download_path = Path.cwd() / "download/adj_day01"
    if catalog_path is None:
        catalog_path = Path.cwd() / "catalog/day01"    

    # 交易场地判断，回测默认为SIM
    if  venue_name is None:
        venue_name = "VA"

    # 读取数据并使用wrangler转换为parquet
    time_start = time.time()
    # 读取数据并使用wrangler转换为parquet
    if catalog_path.exists():
        shutil.rmtree(catalog_path, ignore_errors=True)
    catalog_path.mkdir(parents=True, exist_ok=True)
    catalog = ParquetDataCatalog(catalog_path)

    csv_lists = list(Path(download_path).expanduser().iterdir())
    with tqdm(total=len(csv_lists), desc=f"整理日线数据", unit="", leave=False) as pbar:  
        for csvfile in csv_lists:     
            # 判断是否最新数据，若是则跳过
            instrument = str(csvfile).split("\\")[-1][:-4]    
            if jude_file_newest(f"{catalog_path}/data/bar/{instrument}.VA-1-MINUTE-LAST-EXTERNAL"):
                continue

            df = pd.read_csv(
                filepath_or_buffer=csvfile,                                                                     # Input CSV file                    
                header=0,                                                                                       # 1st row in CSV files
                names=["time", "open", "high", "low", "close", "pre_close", "volume", "amount"],                # Specify names to individual columns
                usecols=["time", "open", "high", "low", "close", "volume"],                                     # Read only these columns from CSV file into dataframe
                parse_dates=["time"],                                                                           # Specify columns containing date/time
                date_format="%Y-%m-%d %H:%M:%S",                                                                # Format for parsing datetime
                encoding="utf-8-sig",
                sep=","
            )
            # 将列转换为带UTC时区的索引
            df["time"] = pd.to_datetime(df["time"], utc=True)  # 直接指定为UTC
            df = df.set_index("time")  # 设置为索引
            df = df.sort_index()
            # 去除重复的时间索引
            df = df[~df.index.duplicated(keep='first')]
                        
            s_type = get_tr_code_type(instrument)    
            if "STK" in s_type:
                instrument_id = TantraInstrumentProvider.equity_stk(symbol=instrument,venue=venue_name)
            elif "BOND" in s_type:
                instrument_id = TantraInstrumentProvider.equity_bond(symbol=instrument,venue=venue_name)
            elif "FUND" in s_type:
                instrument_id = TantraInstrumentProvider.equity_fund(symbol=instrument,venue=venue_name)
            elif "IDX" in s_type:
                instrument_id = TantraInstrumentProvider.equity_idx(symbol=instrument,venue=venue_name)
            # 创建处理器实例
            wrangler = BarDataWrangler(
                bar_type=BarType(
                    instrument_id=instrument_id.id,
                    bar_spec=BarSpecification(1, BarAggregation.DAY, PriceType.LAST),
                ),
                instrument=instrument_id
            )

            #数据合规检查：数值过大，高、低不对
            df = df.fillna(0)
            if os.name == 'nt':  # Windows系统
                df['volume'] = df['volume'] / 10000 # 防止数值过大
            df['high'] = df.apply(lambda x: max(max(x['high'],x['low']), max(x['open'], x['close'])), axis=1)
            df['low'] = df.apply(lambda x: min(min(x['high'], x['low']), min(x['open'], x['close'])), axis=1)

            nautilus_bars = wrangler.process(df)
            if len(nautilus_bars) <= 0:
                continue
            catalog.write_data([instrument_id])
            catalog.write_data(nautilus_bars)

            pbar.update(1)
            pbar.set_postfix({"正在整理": instrument, "进度": f"{pbar.n}/{pbar.total}"})        
    print(f"日线数据整理完成！数量:{len(csv_lists)}, 耗时:{(time.time() - time_start):0.2f}s")

def load_sp_data(
        sp_name: str|list = None,
        start_date: str = None,
        end_date: str = None,
        download_path: str = None,
    ):  
    # # sp_name枚举：WM(全市场),GP(高平),ZP(中平),DP(低平),GQ(高权),ZQ(中权),DQ(低权),GQ50(高权50),GQ80(高权80),ZQm(中权m),DQ150(低权150),DQSX(低权双小),PZ(偏债),PH(平衡),PG(偏股),GF80(高风险80),ZFm(中风险m),DF150(低风险150)
    if sp_name is None:
        sp_name = ["WM", "GP", "ZP", "DP", "GQ", "ZQ", "DQ", "GQ50", "GQ80", "ZQm", "DQ150", "DQSX", "PZ", "PH", "PG", "GF80", "ZFm", "DF150"]      
    # 默认开始日期
    if start_date is None:
        start_date = "2022-01-01"
    if end_date is None:
        end_date = datetime.now().strftime("%Y-%m-%d")
    # 默认下载路径
    if download_path is None:
        download_path = Path.cwd() / "download/sp"
    if not download_path.exists():
        download_path.mkdir(parents=True)

    if isinstance(sp_name, str):
        sp_name = [sp_name]
    
    # 初始化数仓
    dw = DW()
    with tqdm(total=len(sp_name), desc=f"下载股池数据", unit="", leave=False) as tbar: 
        for sp_n in sp_name:
            csvfile = Path.cwd() / f"download/sp/{sp_n}.csv"
            # 判断是否最新数据，若是则跳过
            if jude_file_newest(csvfile):
                continue
            # --
            sp_df = dw.api_get_backtest_sp(sp_name=sp_n, start_date=start_date, end_date=end_date,tp=0, list=5, qs=-3)
            # 保存到csv            
            if sp_df.shape[0] > 0:
                sp_df = sp_df.sort_values(by="date")
                sp_df.to_csv(
                    csvfile, 
                    encoding="utf-8-sig", 
                    sep=",",               # 分隔符（若数据含逗号，可改为|、\t等）
                    index=False,           # 关闭索引列写入（避免多出一列无意义的数字）
                    lineterminator="\n",  # 统一换行符（避免跨平台格式问题）
                    chunksize=10000        # 大文件分块写入（避免内存溢出，按需调整）
                )
            # 进度条
            tbar.update(1)
            tbar.set_postfix({"当前股池": sp_n})      

def load_tick_data_L1():
    pass

def load_adject_factor_data():
    # 下载复权因子数据
    download_path = Path.cwd() / "download/base"
    if not download_path.exists():
        download_path.mkdir(parents=True)
    
    # 判断是否最新数据，若是则跳过
    if jude_file_newest(download_path / "adjfactor.csv"):
        return
        
    factor_df = dw.redis_get_base("adjfactor")
    factor_df.to_csv(
        download_path / "adjfactor.csv", 
        encoding="utf-8-sig", 
        sep=",",               # 分隔符（若数据含逗号，可改为|、\t等）
        index=False,           # 关闭索引列写入（避免多出一列无意义的数字）
        lineterminator="\n",  # 统一换行符（避免跨平台格式问题）
        chunksize=10000        # 大文件分块写入（避免内存溢出，按需调整）
    )

'''复权'''
def process_adj_min01():    
    # 原始数据进行复权处理（默认前复权，后复权因子数据不全）：日线，分钟线
    # 日线数据路径download/base/raw_day01，分钟线数据路径download/base/raw_min01
    # 处理好的数据日线放到download/base/adj_day01中，分钟线数据放到download/base/adj_min01中，格式与原数据保持一致
    
    # 确定复权类型
    factor_col = 'fward_factor'  # 前复权因子(非累积)
    adj_name = '前复权'
    
    # 读取复权因子
    factor_path = Path.cwd() / "download/base/adjfactor.csv"
    if not factor_path.exists():
        print(f"复权因子文件不存在: {factor_path}")
        return
    
    adjfactor_df = pd.read_csv(
        filepath_or_buffer=factor_path,
        header=0,
        index_col=None,
        encoding="utf-8-sig",
        sep=","
    )
    
    # 转换时间为datetime格式
    adjfactor_df['time'] = pd.to_datetime(adjfactor_df['time'], format='%Y-%m-%d %H:%M:%S')
    
    # 处理分钟线数据
    print(f"\n开始处理分钟线数据 - {adj_name}")
    _process_adj_bar_data(
        raw_path=Path.cwd() / "download/raw_min01",
        adj_path=Path.cwd() / "download/adj_min01",
        adjfactor_df=adjfactor_df,
        factor_col=factor_col,
        adj_name=adj_name,
        data_type='min'
    )
    
    print(f"\n{adj_name}处理完成！")

def process_adj_day01():    
    # 原始数据进行复权处理（默认前复权，后复权因子数据不全）：日线，分钟线
    # 日线数据路径download/base/raw_day01，分钟线数据路径download/base/raw_min01
    # 处理好的数据日线放到download/base/adj_day01中，分钟线数据放到download/base/adj_min01中，格式与原数据保持一致
    
    # 确定复权类型
    factor_col = 'fward_factor'  # 前复权因子(非累积)
    adj_name = '前复权'
    
    # 读取复权因子
    factor_path = Path.cwd() / "download/base/adjfactor.csv"
    if not factor_path.exists():
        print(f"复权因子文件不存在: {factor_path}")
        return
    
    adjfactor_df = pd.read_csv(
        filepath_or_buffer=factor_path,
        header=0,
        index_col=None,
        encoding="utf-8-sig",
        sep=","
    )
    
    # 转换时间为datetime格式
    adjfactor_df['time'] = pd.to_datetime(adjfactor_df['time'], format='%Y-%m-%d %H:%M:%S')
    
    # 处理日线数据
    print(f"\n开始处理日线数据 - {adj_name}")
    _process_adj_bar_data(
        raw_path=Path.cwd() / "download/raw_day01",
        adj_path=Path.cwd() / "download/adj_day01",
        adjfactor_df=adjfactor_df,
        factor_col=factor_col,
        adj_name=adj_name,
        data_type='day'
    )    
    print(f"\n{adj_name}处理完成！")


def _process_adj_single_bar_file(args):
    """处理单个CSV文件的辅助函数，用于多进程
    
    Args:
        args: 元组 (csv_file, adj_path, adjfactor_df_dict, factor_col, data_type)
    """
    csv_file, adj_path, adjfactor_df_dict, factor_col, data_type = args
    try:
        # 获取标的代码
        tr_code = csv_file.stem  # 文件名不含扩展名
        output_file = adj_path / f"{tr_code}.csv"
        
        if tr_code == 'record':
            return f"Skipped: {tr_code} (record file)"

        # 判断是否最新数据，若是则跳过
        if jude_file_newest(output_file):
            return f"Skipped: {tr_code} (already up to date)"
    
        # 读取原始数据       
        if data_type == 'day':
            dtype_dict = {
                "time": str,
                "open": float,
                "high": float,
                "low": float,
                "close": float,
                "pre_close": float,
                "volume": float,
                "amount": float,
            }
            raw_df = pd.read_csv(
                filepath_or_buffer=csv_file,
                header=0,
                names=["time", "open", "high", "low", "close", "pre_close", "volume", "amount"],
                encoding="utf-8-sig",
                sep=",",
                dtype=dtype_dict
            )
        else:  # min
            dtype_dict = {
                "tr_code": str,
                "time": str,
                "open": float,
                "high": float,
                "low": float,
                "close": float,
                "volume": float,
                "amount": float,
            }
            raw_df = pd.read_csv(
                filepath_or_buffer=csv_file,
                header=0,
                names=["tr_code", "time", "open", "high", "low", "close", "volume", "amount"],
                encoding="utf-8-sig",
                sep=",",
                dtype=dtype_dict
            )
        
        # 检查数据是否为空
        if raw_df is None or raw_df.shape[0] == 0:
            return f"Skipped: {tr_code} (empty data)"
        
        # 转换时间为datetime格式
        raw_df['time'] = pd.to_datetime(raw_df['time'], format='%Y-%m-%d %H:%M:%S')
        
        # 获取该标的的复权因子（从字典中查找）
        factor_df = adjfactor_df_dict.get(tr_code, None)
        
        if factor_df is None or factor_df.shape[0] == 0:
            # 如果没有复权因子，直接复制原数据
            adj_df = raw_df.copy()
        else:
            # 转换时间为日期(去掉时分秒)，用于匹配
            if data_type == 'day':
                factor_df['date_key'] = factor_df['time'].dt.date
                raw_df['date_key'] = raw_df['time'].dt.date
            else:
                # 分钟线使用日期匹配
                factor_df['date_key'] = factor_df['time'].dt.date
                raw_df['date_key'] = raw_df['time'].dt.date
            
            # 按日期排序复权因子
            factor_df = factor_df.sort_values('date_key', ascending=False)
            price_columns = ['open', 'high', 'low', 'close']
            if data_type == 'day':
                price_columns = ['open', 'high', 'low', 'close', 'pre_close']
            
            raw_df['factor'] = 1.0
            for _, row in factor_df.iterrows():
                raw_df.loc[raw_df['date_key'] < row['date_key'], 'factor'] *= row[factor_col]
            
            # 创建复权后的DataFrame
            adj_df = raw_df.copy()
            
            # 对价格列进行复权处理
            for col in price_columns:
                adj_df[col] = adj_df[col] * adj_df['factor']
    
            # 删除临时列
            adj_df = adj_df.drop(columns=['date_key', 'factor'])
        
        # 确保时间格式与原数据一致
        if data_type == 'day':
            adj_df['time'] = adj_df['time'].dt.strftime('%Y-%m-%d %H:%M:%S')
        else:
            adj_df['time'] = adj_df['time'].dt.strftime('%Y-%m-%d %H:%M:%S')
        
        # 保存复权后的数据
        adj_df.to_csv(
            output_file, 
            encoding="utf-8-sig", 
            sep=",",               # 分隔符（若数据含逗号，可改为|、\t等）
            index=False,           # 关闭索引列写入（避免多出一列无意义的数字）
            lineterminator="\n",  # 统一换行符（避免跨平台格式问题）
            chunksize=10000        # 大文件分块写入（避免内存溢出，按需调整）
        )
        
        return f"Processed: {tr_code}"
    except Exception as e:
        return f"Error: {csv_file.name} - {str(e)}"

def _process_adj_bar_data(
        raw_path: Path,
        adj_path: Path,
        adjfactor_df: pd.DataFrame,
        factor_col: str,
        adj_name: str,
        data_type: str
    ):
    """
    处理K线数据的复权
    
    参数:
        raw_path: 原始数据路径
        adj_path: 复权后数据保存路径
        adjfactor_df: 复权因子DataFrame
        factor_col: 使用的复权因子列名
        adj_name: 复权类型名称(用于显示)
        data_type: 数据类型('day'或'min')
    """
    # 检查原始数据路径是否存在
    if not raw_path.exists():
        print(f"原始数据路径不存在: {raw_path}")
        return
    
    # 创建复权后数据保存路径
    if not adj_path.exists():
        adj_path.mkdir(parents=True, exist_ok=True)
    
    # 获取所有CSV文件
    csv_files = list(raw_path.glob("*.csv"))
    if len(csv_files) == 0:
        print(f"没有找到原始数据文件: {raw_path}")
        return
    
    # 将复权因子DataFrame转换为字典，方便多进程访问
    # 每个标的对应一个DataFrame
    adjfactor_df['time'] = pd.to_datetime(adjfactor_df['time'])
    adjfactor_df_dict = {}
    for tr_code in adjfactor_df['tr_code'].unique():
        adjfactor_df_dict[tr_code] = adjfactor_df[adjfactor_df['tr_code'] == tr_code].copy()
    
    # 准备多进程参数
    time_start = time.time()
    num_processes = min(multiprocessing.cpu_count(), len(csv_files))
    print(f"使用 {num_processes} 个进程处理 {len(csv_files)} 个文件...")            
    # 使用多进程池处理
    args_list = [(csv_file, adj_path, adjfactor_df_dict, factor_col, data_type) for csv_file in csv_files]
    with multiprocessing.Pool(processes=num_processes) as pool:
        results = list(tqdm(
            pool.imap(_process_adj_single_bar_file, args_list),
            total=len(csv_files),
            desc=f"处理{data_type}数据({adj_name})",
            unit="",
            leave=False
        ))
    
    # 统计处理结果
    processed = [r for r in results if r.startswith("Processed:")]
    skipped = [r for r in results if r.startswith("Skipped:")]
    errors = [r for r in results if r.startswith("Error:")]
    
    print(f"{data_type}数据{adj_name}处理完成: 成功 {len(processed)} 个, 跳过 {len(skipped)} 个, 错误 {len(errors)} 个, 耗时:{(time.time() - time_start):0.2f}s")
    
    # 打印错误信息
    if errors:
        print("\n错误详情:")
        for error in errors[:10]:  # 只显示前10个错误
            print(f"  {error}")
        if len(errors) > 10:
            print(f"  ... 还有 {len(errors) - 10} 个错误")    
'''复权结束'''

'''辅助函数'''
def _get_tr_codes(type:int=0):
    # 获取需要下载数据的标的代码（tr_codes）
    # type: 0 仅表示转债（默认），1 转债及正股，2 所有股票， 3 所有基金（含ETF）， 4 所有指数
    tr_code_list = []
    if type in [0, 1]:        
        cb_info_df = dw.redis_get_base("cb_info")
        for _, row in cb_info_df.iterrows():    
            if row["债券代码"].startswith("11"):
                cb_tr_code =  row["债券代码"] + ".SH"
                stk_tr_code = row["正股代码"] + ".SH"
            else:
                cb_tr_code =  row["债券代码"] + ".SZ"
                stk_tr_code = row["正股代码"] + ".SZ"
            tr_code_list.append(cb_tr_code)
            if type == 1:
                tr_code_list.append(stk_tr_code)
    elif type in [2, 3, 4]:
        stk_info_df = dw.redis_get_base("stk_info") 
        for _, row in stk_info_df.iterrows():
            if type == 2:
                if row["type_id"] == "STK":
                    tr_code_list.append(row["tr_code"])
            elif type == 3:
                if row["type_id"] == "FUND":
                    tr_code_list.append(row["tr_code"])
            elif type == 4:
                if row["type_id"] == "IDX":
                    tr_code_list.append(row["tr_code"])
    return tr_code_list

# 日期时间段按月划分，方便取数据
def _get_month_start_end(start_date_str, end_date_str, date_format="%Y-%m-%d"):
    """
    获取指定时间段内每个月的月初和月末日期
    
    参数:
        start_date_str: 开始日期字符串，默认格式为"%Y-%m-%d"
        end_date_str: 结束日期字符串，默认格式为"%Y-%m-%d"
        date_format: 日期字符串的格式，默认为"%Y-%m-%d"
    
    返回:
        字典列表，每个字典包含年份、月份、月初和月末日期
    """
    # 转换为日期对象
    start_date = datetime.strptime(start_date_str, date_format)
    end_date = datetime.strptime(end_date_str, date_format)
    
    result = []
    current_date = start_date
    
    while current_date <= end_date:
        # 获取当前月份的第一天
        year = current_date.year
        month = current_date.month
        first_day = datetime(year, month, 1)
        
        # 获取当前月份的最后一天
        if month == 12:
            next_month = 1
            next_year = year + 1
        else:
            next_month = month + 1
            next_year = year
        # 下个月第一天减去一天就是本月最后一天
        last_day = datetime(next_year, next_month, 1) - timedelta(days=1)
        
        # 确保月末日期不超过结束日期
        if last_day > end_date:
            last_day = end_date
        
        # 确保月初日期不早于开始日期
        if first_day < start_date:
            first_day = start_date
        
        result.append({
            "year": year,
            "month": month,
            "start_date": first_day.strftime(date_format),
            "end_date": last_day.strftime(date_format)
        })
        
        # 移动到下个月的第一天
        current_date = datetime(next_year, next_month, 1)
    
    return result
'''辅助函数结束'''

if __name__ == "__main__":
    start_time = time.time()
    # 下载交易日，用于对齐数据
    load_trading_dates()
    print(f"1.交易日历下载完成...")

    # 下载历史股池
    # sp_name枚举：WM(全市场),GP(高平),ZP(中平),DP(低平),GQ(高权),ZQ(中权),DQ(低权),GQ50(高权50),GQ80(高权80),ZQm(中权m),DQ150(低权150),DQSX(低权双小),PZ(偏债),PH(平衡),PG(偏股),GF80(高风险80),ZFm(中风险m),DF150(低风险150)
    load_sp_data()
    print(f"2.历史股池下载完成...")

    # 下载复权因子数据
    load_adject_factor_data()
    print(f"3.复权因子下载完成...")

    # 下载日线bar数据(一般只需要指数日线数据)
    # type: 0 仅表示转债（默认），1 转债及正股，2 所有股票， 3 所有基金（含ETF）， 4 所有指数
    type_list = [0,3,4] # 支持多个，一般日线数据只需要指数日线数据
    load_bar_data_day01(type_list=type_list)
    print(f"4.日线数据下载完成...")

    # 下载1分钟bar数据
    # type: 0 仅表示转债（默认），1 转债及正股，2 所有股票， 3 所有基金（含ETF）， 4 所有指数
    type_list = [0] # 支持多个，根据需要选取
    load_bar_data_min01(type_list=type_list)  
    print(f"5.可转债分钟线数据下载完成...")

    type_list = [3] # 支持多个，根据需要选取
    load_bar_data_min01(type_list=type_list)  
    print(f"6.基金分钟线数据下载完成...")

    # 数据检查
    bl_day01 = check_raw_data_day01()    
    bl_min01 = check_raw_data_min01()    
    print(f"7.数据检查完成...")

    '''
    # # 以下数据类型待完善 
    # 下载L1 tick数据
    # load_tick_data_L1()
    # # 下载自定义数据
    # load_factor_data()
    '''
    if bl_day01 and bl_min01:

        # 对原始数据复权：日线，分钟线
        process_adj_min01()
        process_adj_day01()       
        print(f"8.复权处理完成...")

        # # 整理复权数据为nautilus trader格式
        wrangler_bar_data_min01()
        wrangler_bar_data_day01()
        print(f"9.数据整理完成...")

        # 检查parquet数据文件，如果发现损坏文件，可以设置auto_delete=True自动删除
        check_parquet_data_min01(auto_delete=False)
        check_parquet_data_day01(auto_delete=False)
        print(f"10.parquet数据检查完成...")

        print(f"√[数据下载并整理完成]")

    end_time = time.time()
    print(f"总耗时：{(end_time - start_time):0.2f}s")
    exit(0)

