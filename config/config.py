from dotenv import load_dotenv
import os

load_dotenv()

API_KEY = os.getenv("API_KEY")

GTFS_URL = "https://api.nationaltransport.ie/gtfsr/v2/Vehicles"