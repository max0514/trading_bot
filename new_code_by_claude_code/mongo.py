from pymongo import MongoClient
from urllib.parse import quote_plus
import pandas as pd
from dotenv import load_dotenv
import os


def _load_config():
    load_dotenv()


_load_config()


class Mongo:

    def __init__(self, db, collection):
        # Set the MongoDB Atlas username and password
        mgdb_username = str(os.getenv('MONGODB_USER'))
        mgdb_password = str(os.getenv('MONGODB_PASSWORD'))

        # Construct the MongoDB Atlas connection string
        connection_string = (
            f"mongodb+srv://{quote_plus(mgdb_username)}:{quote_plus(mgdb_password)}"
            f"@test.vpelt5i.mongodb.net/trading_bot?retryWrites=true&w=majority"
        )

        # Create a MongoClient object
        client = MongoClient(connection_string, tlsAllowInvalidCertificates=True)
        self.db = client[db]
        self.collection = client[db][collection]

    # ------------------------------------------------------------------ #
    # Write                                                                #
    # ------------------------------------------------------------------ #

    def send_document(self, record: dict):
        """
        Upsert a single record keyed on (stock_id, Timestamp).
        This prevents duplicate rows on repeated runs.
        """
        try:
            filter_key = {
                'stock_id': record.get('stock_id'),
                'Timestamp': record.get('Timestamp'),
            }
            self.collection.update_one(filter_key, {'$set': record}, upsert=True)
        except Exception as e:
            print(f'[send_document] Error: {e}')

    # ------------------------------------------------------------------ #
    # Read                                                                 #
    # ------------------------------------------------------------------ #

    def get_oldest_data_date(self):
        doc = self.collection.find_one()
        return doc['Timestamp'] if doc else None

    def get_latest_data_date(self, stock_id=None):
        """Return the latest Timestamp in the collection (optionally filtered by stock_id)."""
        query = {'stock_id': stock_id} if stock_id else {}
        try:
            doc = self.collection.find_one(query, sort=[('Timestamp', -1)])
            return doc['Timestamp'] if doc else None
        except Exception:
            return None

    def get_data_by_stock_id(self, stock_id: str) -> pd.DataFrame:
        """
        Return a DataFrame of all records matching stock_id.
        Always returns a DataFrame (never None); returns empty DataFrame if
        no data exists or an error occurs.
        """
        try:
            result = list(self.collection.find({'stock_id': stock_id}))
            if not result:
                return pd.DataFrame()
            df = pd.DataFrame(result)
            df.drop(columns=['_id'], inplace=True, errors='ignore')
            return df
        except Exception as e:
            print(f'[get_data_by_stock_id] Error for stock_id={stock_id}: {e}')
            return pd.DataFrame()

    def get_month_revenue_growth_rate(self, stock_id=2330):
        df = self.get_data_by_stock_id(str(stock_id))
        if df.empty:
            return pd.Series(dtype=float)
        df['month_revenue_growth_rate'] = df['當月營收'].pct_change() * 100
        df = df.set_index('Timestamp')
        return df['month_revenue_growth_rate']

    def get_data_by_date(self, date_string: str = '2012-02-29') -> pd.DataFrame:
        """Return all records matching a specific date."""
        try:
            df = pd.DataFrame(self.collection.find({'Timestamp': str(date_string)}))
            df.drop(columns=['_id'], inplace=True, errors='ignore')
            return df
        except Exception as e:
            print(e)
            raise Exception(f'date_string "{date_string}" may be invalid or produced no results.')

    def get_all_data(self) -> pd.DataFrame:
        """Return every document in the collection as a DataFrame."""
        result = self.collection.find({})
        return pd.DataFrame(result)

    def get_stock_id_list(self):
        """Return the hard-coded list of listed Taiwan stock IDs."""
        return [
            1101, 1102, 1103, 1104, 1108, 1109, 1110, 1201, 1203, 1210,
            1213, 1215, 1216, 1217, 1218, 1219, 1220, 1225, 1227, 1229,
            1231, 1232, 1233, 1234, 1235, 1236, 1256, 1303, 1304, 1305,
            1307, 1308, 1309, 1310, 1312, 1313, 1314, 1315, 1316, 1319,
            1321, 1323, 1324, 1325, 1326, 1337, 1338, 1339, 1340, 1402,
            1409, 1410, 1413, 1414, 1416, 1417, 1418, 1419, 1423, 1432,
            1434, 1435, 1436, 1437, 1438, 1439, 1440, 1441, 1442, 1443,
            1444, 1445, 1446, 1447, 1449, 1451, 1452, 1453, 1454, 1455,
            1456, 1457, 1459, 1460, 1463, 1464, 1465, 1466, 1467, 1468,
            1469, 1470, 1471, 1472, 1473, 1474, 1475, 1476, 1477, 1503,
            1504, 1506, 1507, 1512, 1513, 1514, 1515, 1516, 1517, 1519,
            1521, 1522, 1524, 1525, 1526, 1527, 1528, 1529, 1530, 1531,
            1532, 1533, 1535, 1536, 1537, 1538, 1539, 1540, 1541, 1558,
            1560, 1568, 1582, 1583, 1589, 1590, 1592, 1603, 1604, 1605,
            1608, 1609, 1611, 1612, 1613, 1614, 1615, 1616, 1617, 1618,
            1701, 1702, 1704, 1707, 1708, 1709, 1710, 1711, 1712, 1713,
            1714, 1715, 1717, 1718, 1720, 1721, 1722, 1723, 1724, 1725,
            1726, 1727, 1729, 1730, 1731, 1732, 1733, 1734, 1735, 1736,
            1737, 1762, 1773, 1783, 1786, 1789, 1802, 1805, 1806, 1808,
            1809, 1810, 1817, 1903, 1904, 1905, 1906, 1907, 1909, 2002,
            2006, 2007, 2008, 2009, 2010, 2012, 2013, 2014, 2015, 2017,
            2020, 2022, 2023, 2024, 2025, 2027, 2028, 2029, 2030, 2031,
            2032, 2033, 2034, 2038, 2049, 2059, 2062, 2069, 2101, 2102,
            2103, 2104, 2105, 2106, 2107, 2108, 2109, 2114, 2115, 2201,
            2204, 2206, 2207, 2208, 2227, 2228, 2231, 2236, 2239, 2301,
            2302, 2303, 2305, 2308, 2311, 2312, 2313, 2314, 2316, 2317,
            2321, 2323, 2324, 2325, 2327, 2328, 2329, 2330, 2331, 2332,
            2337, 2338, 2340, 2342, 2344, 2345, 2347, 2348, 2349, 2351,
            2352, 2353, 2354, 2355, 2356, 2357, 2358, 2359, 2360, 2362,
            2363, 2364, 2365, 2367, 2368, 2369, 2371, 2373, 2374, 2375,
            2376, 2377, 2379, 2380, 2382, 2383, 2385, 2387, 2388, 2390,
            2392, 2393, 2395, 2397, 2399, 2401, 2402, 2404, 2405, 2406,
            2408, 2409, 2412, 2413, 2414, 2415, 2417, 2419, 2420, 2421,
            2423, 2424, 2425, 2426, 2427, 2428, 2429, 2430, 2431, 2433,
            2434, 2436, 2437, 2438, 2439, 2440, 2441, 2442, 2443, 2444,
            2448, 2449, 2450, 2451, 2453, 2454, 2455, 2456, 2457, 2458,
            2459, 2460, 2461, 2462, 2464, 2465, 2466, 2467, 2468, 2471,
            2472, 2474, 2475, 2476, 2477, 2478, 2480, 2481, 2482, 2483,
            2484, 2485, 2486, 2488, 2489, 2491, 2492, 2493, 2495, 2496,
            2497, 2498, 2499, 2501, 2504, 2505, 2506, 2509, 2511, 2514,
            2515, 2516, 2520, 2524, 2527, 2528, 2530, 2534, 2535, 2536,
            2537, 2538, 2539, 2540, 2542, 2543, 2545, 2546, 2547, 2548,
            2597, 2601, 2603, 2605, 2606, 2607, 2608, 2609, 2610, 2611,
            2612, 2613, 2614, 2615, 2616, 2617, 2618, 2634, 2637, 2642,
            2701, 2702, 2704, 2705, 2706, 2707, 2712, 2722, 2723, 2727,
            2731, 2801, 2809, 2812, 2816, 2820, 2823, 2832, 2834, 2836,
            2838, 2841, 2845, 2849, 2850, 2851, 2852, 2855, 2856, 2867,
            2880, 2881, 2882, 2883, 2884, 2885, 2886, 2887, 2888, 2889,
            2890, 2891, 2892, 2901, 2903, 2904, 2905, 2906, 2908, 2910,
            2911, 2912, 2913, 2915, 2923, 2929, 3002, 3003, 3004, 3005,
            3006, 3008, 3010, 3011, 3013, 3014, 3015, 3016, 3017, 3018,
            3019, 3021, 3022, 3023, 3024, 3025, 3026, 3027, 3028, 3029,
            3030, 3031, 3032, 3033, 3034, 3035, 3036, 3037, 3038, 3040,
            3041, 3042, 3043, 3044, 3045, 3046, 3047, 3048, 3049, 3050,
            3051, 3052, 3054, 3055, 3056, 3057, 3058, 3059, 3060, 3062,
            3090, 3094, 3130, 3149, 3164, 3167, 3189, 3209, 3229, 3231,
            3257, 3266, 3296, 3305, 3308, 3311, 3312, 3315, 3321, 3338,
            3356, 3376, 3380, 3383, 3406, 3413, 3416, 3419, 3432, 3437,
            3443, 3450, 3454, 3474, 3481, 3494, 3501, 3504, 3514, 3515,
            3518, 3519, 3532, 3533, 3535, 3536, 3545, 3550, 3557, 3559,
            3561, 3573, 3576, 3579, 3583, 3584, 3588, 3591, 3593, 3596,
            3598, 3605, 3607, 3617, 3622, 3645, 3653, 3661, 3665, 3669,
            3673, 3679, 3682, 3686, 3694, 3698, 3701, 3702, 3703, 3704,
            3705, 3706, 4104, 4106, 4108, 4119, 4133, 4137, 4141, 4142,
            4144, 4164, 4190, 4306, 4414, 4426, 4526, 4532, 4536, 4545,
            4551, 4555, 4557, 4720, 4722, 4725, 4733, 4737, 4746, 4755,
            4763, 4904, 4906, 4912, 4915, 4916, 4919, 4927, 4930, 4934,
            4935, 4938, 4942, 4952, 4956, 4958, 4960, 4968, 4976, 4977,
            4984, 4994, 4999, 5007, 5203, 5215, 5225, 5234, 5243, 5259,
            5264, 5269, 5285, 5288, 5305, 5388, 5434, 5469, 5471,
        ]
