import sys
from binance import ThreadedWebsocketManager, AsyncClient
import pandas as pd
from binance import Client
from datetime import datetime
import os
from typing import Union, List, Dict
from multiprocessing import Process


class CollectCoinData(Process):

    def __init__(self, coin_name: str):
        super().__init__()
        self.coin = coin_name.upper() + "USDT"
        self.connection = Client()
        self.data_directory = f".\\data_websocket\\{self.coin}"
        self.create_directory()
        self.token_info: Dict = self.connection.get_symbol_info(self.coin)
        self.df_1m: Union[pd.DataFrame, None] = None
        self.df_5m: Union[pd.DataFrame, None] = None
        self.df_15m: Union[pd.DataFrame, None] = None
        self.df_30m: Union[pd.DataFrame, None] = None
        self.df_1h: Union[pd.DataFrame, None] = None
        self.df_2h: Union[pd.DataFrame, None] = None
        self.df_4h: Union[pd.DataFrame, None] = None
        self.df_1d: Union[pd.DataFrame, None] = None
        self.df_trade: Union[pd.DataFrame, None] = None
        self.df_order_book: Union[pd.DataFrame, None] = None

    def run(self) -> None:
        if self.token_info is None:
            print(f"{self.coin} not found in Binance!")
            sys.exit(-1)
        self.update_historical_data()
        self.update_websocket()

    @staticmethod
    def clean_data(data: List[List], data_type: str) -> List[List]:
        if data_type == "kline":
            for records in data:
                open_time = str(records[0])[0:-3]
                close_time = str(records[6])[0:-3]
                records[0] = str(datetime.utcfromtimestamp(int(open_time)))
                records[6] = str(datetime.utcfromtimestamp(int(close_time)))
                records[8] = str(records[8])
                records.pop()
            last_record: str = data[-1][6]
            last_close_time: datetime = datetime.strptime(last_record, '%Y-%m-%d %H:%M:%S')
            if last_close_time > datetime.utcnow():
                data.pop()
            if len(data) > 1000:
                return data[-1000:]
            else:
                return data

        elif data_type == "trade":
            for records in data:
                last_update_time = str(records[0])[0:-3]
                records[0] = str(datetime.utcfromtimestamp(int(last_update_time)))

            return data

    def update_dataframe(self, new_record: List[List], dataframe: pd.DataFrame, data_type: str):
        if data_type == "kline":
            time_frame: str = new_record[0][11]
            dataframe.loc[len(dataframe)] = CollectCoinData.clean_data(new_record, "kline")[0]
            print(f"{new_record[0][6]} added to dataframe {time_frame} for {self.coin} pair")
            if len(dataframe) > 1000:
                dataframe.drop(labels=0, inplace=True, axis=0)
                dataframe.reset_index(inplace=True, drop=True)
            dataframe.to_csv(f"{self.data_directory}\\{self.coin}_{time_frame}.csv", index=False)

        elif data_type == "trade":
            df: pd.DataFrame = CollectCoinData.clean_data(new_record, "trade")[0]
            dataframe.append(df)
            print(f"trade added for {self.coin}")

    def create_directory(self) -> None:
        try:
            os.mkdir(self.data_directory)
        except FileExistsError:
            pass

    def save_initial_data(self, data: List[List], time_frame: str) -> pd.DataFrame:
        df: pd.DataFrame = pd.DataFrame(data,
                                        columns=["open_time", "open", "high", "low", "close", "volume",
                                                 "close_time",
                                                 "quote_asset_volume", "number_of_trades",
                                                 "taker_buy_base_asset_volume",
                                                 "taker_buy_quote_asset_volume"])
        file_name = self.coin + "_" + time_frame
        df.to_csv(f"{self.data_directory}\\{file_name}.csv", index=False)
        print(f"initial data for {file_name} saved successfully!")
        return df

    def get_initial_data_1m(self) -> pd.DataFrame:
        initial_data_1m: List[List] = self.connection.get_historical_klines(symbol=self.coin,
                                                                            interval=self.connection
                                                                            .KLINE_INTERVAL_1MINUTE,
                                                                            start_str="19 hours ago UTC")

        return self.save_initial_data(data=CollectCoinData.clean_data(data=initial_data_1m,data_type="kline"), time_frame="1m")

    def get_initial_data_5m(self) -> pd.DataFrame:

        initial_data_5m: List[List] = self.connection.get_historical_klines(symbol=self.coin,
                                                                            interval=self.connection.
                                                                            KLINE_INTERVAL_5MINUTE,
                                                                            start_str="4 days ago UTC")

        return self.save_initial_data(data=CollectCoinData.clean_data(data=initial_data_5m,data_type="kline"), time_frame="5m")

    def get_initial_data_15m(self) -> pd.DataFrame:

        initial_data_15m: List = self.connection.get_historical_klines(symbol=self.coin,
                                                                       interval=self.connection.KLINE_INTERVAL_15MINUTE,
                                                                       start_str="12 days ago UTC")

        return self.save_initial_data(data=CollectCoinData.clean_data(data=initial_data_15m,data_type="kline"), time_frame="15m")

    def get_initial_data_30m(self) -> pd.DataFrame:

        initial_data_30m: List = self.connection.get_historical_klines(symbol=self.coin,
                                                                       interval=self.connection.KLINE_INTERVAL_30MINUTE,
                                                                       start_str="23 days ago UTC")

        return self.save_initial_data(data=CollectCoinData.clean_data(data=initial_data_30m,data_type="kline"), time_frame="30m")

    def get_initial_data_1h(self) -> pd.DataFrame:
        # check_system_status(connection=connection)
        # start_1h_candle: datetime = datetime.utcnow() - timedelta(43)
        initial_data_1h: List = self.connection.get_historical_klines(symbol=self.coin,
                                                                      interval=self.connection.KLINE_INTERVAL_1HOUR,
                                                                      start_str="44 days ago UTC")

        return self.save_initial_data(data=CollectCoinData.clean_data(data=initial_data_1h,data_type="kline"), time_frame="1h")

    def get_initial_data_2h(self) -> pd.DataFrame:

        initial_data_2h: List = self.connection.get_historical_klines(symbol=self.coin,
                                                                      interval=self.connection.KLINE_INTERVAL_2HOUR,
                                                                      start_str="85 days ago UTC")

        return self.save_initial_data(data=CollectCoinData.clean_data(data=initial_data_2h,data_type="kline"), time_frame="2h")

    def get_initial_data_4h(self) -> pd.DataFrame:

        initial_data_4h: List = self.connection.get_historical_klines(symbol=self.coin,
                                                                      interval=self.connection.KLINE_INTERVAL_4HOUR,
                                                                      start_str="168 days ago UTC")

        return self.save_initial_data(data=CollectCoinData.clean_data(data=initial_data_4h,data_type="kline"), time_frame="4h")

    def get_initial_data_1d(self) -> pd.DataFrame:
        current_date: datetime = datetime.utcnow()
        if self.coin == "BTCUSDT":
            BTC_START_DATE: str = "01-Jan-2015"
            initial_data_1day: List = self.connection.get_historical_klines(symbol=self.coin,
                                                                            interval=self.connection.KLINE_INTERVAL_1DAY,
                                                                            start_str=BTC_START_DATE,
                                                                            end_str=current_date.strftime("%d-%b-%Y"))
        else:
            initial_data_1day: List = self.connection.get_historical_klines(symbol=self.coin,
                                                                            interval=self.connection.KLINE_INTERVAL_1DAY,
                                                                            start_str="1003 days ago UTC")
        CollectCoinData.clean_data(data=initial_data_1day,data_type="kline")

        return self.save_initial_data(data=initial_data_1day, time_frame="1d")

    def get_recent_trades(self) -> pd.DataFrame:
        recent_trades: List = self.connection.get_recent_trades(symbol=self.coin, limit=1000)
        trade_data: List[List] = [[0]*5]*1000
        index: int = 0
        for records in recent_trades:
            trade_time = str(records['time'])[0:-3]
            trade_data[index][0] = str(datetime.utcfromtimestamp(int(trade_time)))
            trade_data[index][1] = records['price']
            trade_data[index][2] = records['qty']
            trade_data[index][3] = records['isBuyerMaker']
            trade_data[index][4] = records['isBestMatch']

            index += 1

        df: pd.DataFrame = trade_data
        return df

    def update_historical_data(self):

        self.df_1d = self.get_initial_data_1d()

        self.df_4h = self.get_initial_data_4h()

        self.df_2h = self.get_initial_data_2h()

        self.df_1h = self.get_initial_data_1h()

        self.df_30m = self.get_initial_data_30m()

        self.df_15m = self.get_initial_data_15m()

        self.df_5m = self.get_initial_data_5m()

        self.df_1m = self.get_initial_data_1m()

        self.df_trade = self.get_recent_trades()

        self.connection.close_connection()

    def update_websocket(self):
        twm = ThreadedWebsocketManager()
        twm.start()

        def handle_socket_message(message: Dict):
            if message['e'] == "kline":
                candle_status: bool = message['k']['x']
                if candle_status:
                    data: Dict = message['k']
                    candle_data: List[List] = [[0] * 12]
                    candle_data[0][0] = data['t']
                    candle_data[0][1] = data['o']
                    candle_data[0][2] = data['h']
                    candle_data[0][3] = data['l']
                    candle_data[0][4] = data['c']
                    candle_data[0][5] = data['v']
                    candle_data[0][6] = data['T']
                    candle_data[0][7] = data['q']
                    candle_data[0][8] = data['n']
                    candle_data[0][9] = data['V']
                    candle_data[0][10] = data['Q']
                    candle_data[0][11] = data['i']  # used for determine candle type

                    if candle_data[0][11] == "1m":
                        self.update_dataframe(new_record=candle_data, dataframe=self.df_1m, data_type="kline")
                    elif candle_data[0][11] == "5m":
                        self.update_dataframe(new_record=candle_data, dataframe=self.df_5m,data_type="kline")
                    elif candle_data[0][11] == "15m":
                        self.update_dataframe(new_record=candle_data, dataframe=self.df_15m,data_type="kline")
                    elif candle_data[0][11] == "30m":
                        self.update_dataframe(new_record=candle_data, dataframe=self.df_30m,data_type="kline")
                    elif candle_data[0][11] == "1h":
                        self.update_dataframe(new_record=candle_data, dataframe=self.df_1h,data_type="kline")
                    elif candle_data[0][11] == "2h":
                        self.update_dataframe(new_record=candle_data, dataframe=self.df_2h,data_type="kline")
                    elif candle_data[0][11] == "4h":
                        self.update_dataframe(new_record=candle_data, dataframe=self.df_4h,data_type="kline")
                    elif candle_data[0][11] == "1d":
                        self.update_dataframe(new_record=candle_data, dataframe=self.df_1d,data_type="kline")

            elif message['e'] == "trade":
                trade_data: List[List] = [[0] * 5]
                trade_data[0][0] = message['T']
                trade_data[0][1] = message['p']
                trade_data[0][2] = message['q']
                trade_data[0][3] = message['m']
                trade_data[0][4] = message['M']
                self.update_dataframe(new_record=trade_data, dataframe=self.df_trade, data_type="trade")

            # do calculation here !!!!

        twm.start_kline_socket(callback=handle_socket_message, symbol=self.coin,
                               interval=AsyncClient.KLINE_INTERVAL_1MINUTE)

        twm.start_kline_socket(callback=handle_socket_message, symbol=self.coin,
                               interval=AsyncClient.KLINE_INTERVAL_5MINUTE)

        twm.start_kline_socket(callback=handle_socket_message, symbol=self.coin,
                               interval=AsyncClient.KLINE_INTERVAL_15MINUTE)

        twm.start_kline_socket(callback=handle_socket_message, symbol=self.coin,
                               interval=AsyncClient.KLINE_INTERVAL_30MINUTE)

        twm.start_kline_socket(callback=handle_socket_message, symbol=self.coin,
                               interval=AsyncClient.KLINE_INTERVAL_1HOUR)

        twm.start_kline_socket(callback=handle_socket_message, symbol=self.coin,
                               interval=AsyncClient.KLINE_INTERVAL_2HOUR)

        twm.start_kline_socket(callback=handle_socket_message, symbol=self.coin,
                               interval=AsyncClient.KLINE_INTERVAL_4HOUR)

        twm.start_kline_socket(callback=handle_socket_message, symbol=self.coin,
                               interval=AsyncClient.KLINE_INTERVAL_1DAY)

        twm.start_trade_socket(callback=handle_socket_message, symbol=self.coin)

        twm.join()


if __name__ == "__main__":
    btc = CollectCoinData("BTC")
    btc.start()

    polkadot = CollectCoinData("DOT")
    polkadot.start()

    solana = CollectCoinData("SOL")
    solana.start()
