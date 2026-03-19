from nautilus_trader.persistence.catalog import ParquetDataCatalog
from nautilus_trader.core.datetime import dt_to_unix_nanos, unix_nanos_to_dt, secs_to_nanos
import pandas as pd

"""预加载数据到缓存"""    
catalog_path = f"catalog/min03"     # 数据目录          
catalog = ParquetDataCatalog(catalog_path)
instruments = catalog.instruments(bar_type=True)
instrument_ids = [inst.id for inst in instruments if str(inst.id) == '110038.SH.VA']
start_date = "2015-01-01"
end_date = "2026-12-31"
bars = catalog.bars(
    instrument_ids=instrument_ids,      # 核心筛选参数：指定标的
    start=dt_to_unix_nanos(start_date), 
    end=dt_to_unix_nanos(end_date)
)
# print(bars)
df = pd.DataFrame([{
    'instrument_id': bar.bar_type.instrument_id,
    'open': float(bar.open),
    'high': float(bar.high),
    'low': float(bar.low),
    'close': float(bar.close),
    'volume': float(bar.volume),
    'date': unix_nanos_to_dt(bar.ts_event)
} for bar in bars], columns=['instrument_id', 'open', 'high', 'low', 'close', 'volume', 'date'])
print(df)


# import nautilus_trader
# print(f"nautilus_trader.__version__：{nautilus_trader.__version__}")