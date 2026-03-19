'''
完对1分钟数据的聚合，可以聚合成自己需要的周期数据，比如5分钟，15分钟，30分钟，60分钟等。
支持多进程并行处理。
'''

from nautilus_trader.persistence.catalog import ParquetDataCatalog
from nautilus_trader.core.datetime import dt_to_unix_nanos, unix_nanos_to_dt
from nautilus_trader.model import Bar
from nautilus_trader.model.objects import Quantity, Price
from pathlib import Path
import pandas as pd
import struct
import time
import pyarrow as pa
from typing import List, Optional, Dict, Tuple
from datetime import datetime
from concurrent.futures import ProcessPoolExecutor, as_completed
import multiprocessing
import os
from tqdm import tqdm

from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.test_kit.providers import CSVTickDataLoader, CSVBarDataLoader
from nautilus_trader.test_kit.providers import TestInstrumentProvider
from nautilus_trader.persistence.wranglers import QuoteTickDataWrangler, BarDataWrangler
from nautilus_trader.persistence.wranglers_v2 import QuoteTickDataWranglerV2, BarDataWranglerV2
from nautilus_trader.model import Bar, QuoteTick

from nautilus_trader.model.enums import PriceType, AggregationSource, BarAggregation
from nautilus_trader.model.data import Bar, BarType
from nautilus_trader.model.data import BarSpecification

try:
    from adapters.tantra.dw.dw import DW
    from adapters.tantra.wrangler.TantraInstrumentProvider import TantraInstrumentProvider
except ImportError:
    DW = None
    TantraInstrumentProvider = None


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

def _aggregate_single_instrument(args: Tuple) -> Tuple[str, int]:
    '''
    单个标的聚合函数（用于多进程）

    Args:
        args: (source_path, target_path, instrument_id, target_interval,
               target_aggregation, overwrite)

    Returns:
        (instrument_id, bar_count)
    '''
    import sys
    sys.path.insert(0, os.getcwd())

    (source_path, target_path, instrument_id, target_interval, target_aggregation, overwrite) = args

    try:
        # 创建新的catalog实例（每个进程需要独立实例）
        source_catalog = ParquetDataCatalog(source_path)
        target_path = Path(target_path)

        # 获取源数据
        source_bars = source_catalog.bars(
            instrument_ids=[instrument_id],
        )

        if not source_bars:
            return (instrument_id, 0)

        df_1min = pd.DataFrame([{
            'open': float(bar.open),
            'high': float(bar.high),
            'low': float(bar.low),
            'close': float(bar.close),
            'volume': float(bar.volume),
            'time': unix_nanos_to_dt(bar.ts_event)
        } for bar in source_bars], columns=['open', 'high', 'low', 'close', 'volume', 'time'])

        # 重新聚合
        df_1min["time"] = pd.to_datetime(df_1min["time"], utc=True)
        df_1min.set_index('time', inplace=True)
        df_1min.sort_index(inplace=True)
        rule = f'{target_interval}min'
        df_rule = df_1min.resample(rule, closed='right', label='right').agg({
                'open': 'first',
                'high': 'max',
                'low': 'min',
                'close': 'last',
                'volume': 'sum',
            }).fillna(0)

        # 数据整理器
        instrument = str(instrument_id)[:-3]
        s_type = get_tr_code_type(instrument)
        venue_name = "VA"

        if TantraInstrumentProvider is None:
            raise RuntimeError("TantraInstrumentProvider 未加载")

        if "STK" in s_type:
            instrument_id = TantraInstrumentProvider.equity_stk(symbol=instrument, venue=venue_name)
        elif "BOND" in s_type:
            instrument_id = TantraInstrumentProvider.equity_bond(symbol=instrument, venue=venue_name)
        elif "FUND" in s_type:
            instrument_id = TantraInstrumentProvider.equity_fund(symbol=instrument, venue=venue_name)
        elif "IDX" in s_type:
            instrument_id = TantraInstrumentProvider.equity_idx(symbol=instrument, venue=venue_name)
        else:
            raise ValueError(f"未知的标的类型: {s_type}")

        wrangler = BarDataWrangler(
            bar_type=BarType(
                instrument_id=instrument_id.id,
                bar_spec=BarSpecification(target_interval, BarAggregation.MINUTE, PriceType.LAST),
            ),
            instrument=instrument_id
        )

        # DataFrame->NautilusBar
        nautilus_bars = wrangler.process(df_rule)

        # 保存parquet
        catalog = ParquetDataCatalog(target_path)
        catalog.write_data([instrument_id])
        catalog.write_data(nautilus_bars)

        return (instrument_id, len(nautilus_bars))

    except Exception as e:
        raise RuntimeError(f"处理 {instrument_id} 失败: {str(e)}") from e

class BarAggregator:
    '''分钟K线聚合器'''

    def __init__(self, source_catalog_path: str, target_catalog_path: str):
        '''
        初始化聚合器

        Args:
            source_catalog_path: 源数据catalog路径
            target_catalog_path: 目标数据catalog路径
        '''
        self.source_catalog_path = source_catalog_path
        self.target_catalog_path = Path(target_catalog_path)

    def aggregate(
        self,
        instrument_ids: Optional[List[str]] = None,
        target_interval: int = 5,
        target_aggregation: str = "MINUTE",
        overwrite: bool = False,
        workers: int = None
    ) -> Dict[str, int]:
        '''
        聚合分钟数据

        Args:
            instrument_ids: 标的ID列表，默认全部
            target_interval: 目标周期，如 5, 15, 30, 60
            target_aggregation: 目标周期类型，默认MINUTE，支持MINUTE, HOUR, DAY
            overwrite: 是否覆盖已存在的文件
            workers: 并行进程数，默认CPU核心数

        Returns:
            Dict[标的ID, 聚合后的bar数量]
        '''

        # 获取所有标的
        source_catalog = ParquetDataCatalog(self.source_catalog_path)
        all_instruments = [str(inst.id) for inst in source_catalog.instruments(bar_type=True)]

        if instrument_ids:
            instrument_ids = [i for i in instrument_ids if i in all_instruments]
        else:
            instrument_ids = all_instruments

        if not instrument_ids:
            print("没有找到可用的标的")
            return {}

        # 设置并行进程数
        workers = workers or max(1, multiprocessing.cpu_count() - 1)
        # 创建目标目录 - 按照 min01 格式
        self.target_catalog_path.mkdir(parents=True, exist_ok=True)
        (self.target_catalog_path / "data" / "equity").mkdir(parents=True, exist_ok=True)
        (self.target_catalog_path / "data" / "bar").mkdir(parents=True, exist_ok=True)

        # 准备参数
        args_list = [
            (self.source_catalog_path, str(self.target_catalog_path), inst_id, target_interval, target_aggregation, overwrite)
            for inst_id in instrument_ids
        ]

        # 多进程处理
        result_stats = {}
        completed = 0
        total = len(args_list)
        errors = []

        with ProcessPoolExecutor(max_workers=workers) as executor:
            futures = {executor.submit(_aggregate_single_instrument, args): args[2] for args in args_list}

            for future in tqdm(as_completed(futures), total=total, desc="聚合进度"):
                try:
                    instrument_id, count = future.result()
                    result_stats[instrument_id] = count
                    completed += 1
                except Exception as e:
                    instrument_id = futures[future]
                    errors.append((instrument_id, str(e)))
                    result_stats[instrument_id] = -1

        # 处理完成后打印摘要
        success_count = sum(1 for v in result_stats.values() if v > 0)
        error_count = len(errors)

        print(f"\n处理完成: 成功 {success_count}, 失败 {error_count}")
        if errors:
            print("失败列表:")
            for inst, err in errors[:10]:
                print(f"  {inst}: {err[:100]}")

        return result_stats


def aggregate_min01_to_period(
    source_path: str = "catalog/min01",
    target_path: str = None,
    instruments: List[str] = None,
    period: int = 5,
    overwrite: bool = False,
    workers: int = None
):
    '''
    便捷函数：聚合1分钟数据到指定周期

    Args:
        source_path: 源数据路径
        target_path: 目标数据路径，默认自动生成
        instruments: 标的ID列表，默认全部
        period: 目标周期（分钟）
        overwrite: 是否覆盖
        workers: 并行进程数，默认CPU核心数-1
    '''
    if target_path is None:
        target_path = f"catalog/min{period:02d}"

    aggregator = BarAggregator(source_path, target_path)

    stats = aggregator.aggregate(
        instrument_ids=instruments,
        target_interval=period,
        target_aggregation="MINUTE",
        overwrite=overwrite,
        workers=workers
    )

    return stats


if __name__ == "__main__":
    start_time = time.time()
    # 聚合数据，1~99分组，支持多进程并行处理
    for period in [ 3]:  # 依次添加你需要的周期数据
        target_path = f"catalog/min{period:02d}"
        stats = aggregate_min01_to_period(
            source_path="catalog/min01",
            target_path=target_path,
            period=period,
            overwrite=True,
            workers=8
        )
        print(f"周期 {period} 分钟聚合完成！")
        total = sum(stats.values())
        print(f"总标的数: {len(stats)}, 总数据条数: {total}")
    end_time = time.time()
    print(f"总耗时: {end_time - start_time:.2f} 秒")
