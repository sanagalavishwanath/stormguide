import httpx


NWS_ALERTS_URL = "https://api.weather.gov/alerts/active"
HEADERS = {
    "User-Agent": "StormGuide sanagalavishwanath17@gmail.com",  # NWS asks apps to identify themselves
    "Accept": "application/geo+json",
}
TIMEOUT_SECONDS = 20

def fetch_alerts(state:str)->list[dict]:
    response=httpx.get(NWS_ALERTS_URL, headers=HEADERS, params={"area": state}, timeout=TIMEOUT_SECONDS)
    response.raise_for_status()
    return response.json()["features"]

def summarize_alert(alert:dict)->dict:
    props=alert["properties"]
    return {
        "id":props.get("id"),
        "event":props.get("event"),
        "severity": props.get("severity"),
        "area": props.get("areaDesc") or "",
        "effective": props.get("effective"),
        "expires": props.get("expires"),
        "has_shape":alert.get("geometry") is not None,
        "zone_count":len(props.get("affectedZones", [])),

    }

def print_alerts(alerts:list[dict])->None:
    print(f"active alerts:{len(alerts)}\n")
    for alert in alerts:
        a=summarize_alert(alert)
        print(f"- {a['event']} | severity: {a['severity']}")
        print(f"  area: {a['area'][:70]}")
        print(f"  effective: {a['effective']} | expires: {a['expires']}")
        print(f"  has shape: {a['has_shape']} | zones: {a['zone_count']}")
        print(f"  id: {a['id']}\n")


if __name__=="__main__":
    state="FL"
    try:
        alerts = fetch_alerts(state)
        print_alerts(alerts)
    except httpx.HTTPStatusError as e:
        print(f"API returned an error: {e.response.status_code}")
    except httpx.RequestError as e:
        print(f"Could not reach the API: {e}")
