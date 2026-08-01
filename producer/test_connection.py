import requests
from config.config import API_KEY, GTFS_URL

print("API Key loaded:", API_KEY is not None)
print("API Key length:", len(API_KEY) if API_KEY else 0)
print("URL:", GTFS_URL)

headers = {
    "Ocp-Apim-Subscription-Key": API_KEY,
    "Accept": "application/x-protobuf"
}

print("\nHeaders being sent:")
print({
    "Ocp-Apim-Subscription-Key": API_KEY[:4] + "..." + API_KEY[-4:],
    "Accept": "application/x-protobuf"
})

try:
    print("\nTrying header authentication...")

    response = requests.get(
        GTFS_URL,
        headers=headers,
        timeout=30
    )

    # If header authentication fails, try Azure query parameter authentication
    if response.status_code == 401:
        print("Header authentication failed. Trying query parameter...")

        response = requests.get(
            GTFS_URL,
            params={
                "subscription-key": API_KEY
            },
            headers={
                "Accept": "application/x-protobuf"
            },
            timeout=30
        )

    print("=" * 50)
    print(f"Status Code    : {response.status_code}")
    print(f"Content-Type   : {response.headers.get('Content-Type')}")
    print(f"Content-Length : {len(response.content)} bytes")
    print("=" * 50)

    if response.status_code == 200:
        print("✅ Successfully connected to TFI GTFS-Realtime API!")

        with open("data/live_feed.pb", "wb") as f:
            f.write(response.content)

        print("✅ Feed saved to data/live_feed.pb")

    else:
        print("❌ API returned an error:")
        print(response.text)

except Exception as e:
    print("❌ Connection failed")
    print(e)