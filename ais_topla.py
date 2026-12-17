"""AISStream'den izlenen gemilerin son konumunu toplar ve siteye gönderir.
Ortam değişkenleri: AISSTREAM_KEY (AISStream anahtarı), SITE_SECRET (sitedeki gizli anahtar),
SITE (örn. https://www.mavivatanharita.com), SURE (dinleme süresi, sn; varsayılan 200)."""
import asyncio, json, os, sys, time, urllib.request, urllib.parse, urllib.error
import websockets

SITE = os.environ.get("SITE", "https://www.mavivatanharita.com").rstrip("/")
SECRET = os.environ["SITE_SECRET"].strip()
KEY = os.environ["AISSTREAM_KEY"].strip()
SURE = int(os.environ.get("SURE", "200"))
WS_URL = os.environ.get("WS_URL", "wss://stream.aisstream.io/v0/stream")
UA = "MaviVatanHarita-Toplayici/1.0"


def site_istek(yol, veri=None):
    url = f"{SITE}/wp-json/mv/v1/{yol}?" + urllib.parse.urlencode({"anahtar": SECRET})
    govde = json.dumps(veri).encode() if veri is not None else None
    r = urllib.request.Request(url, data=govde, headers={"User-Agent": UA, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=30) as y:
            return json.loads(y.read().decode())
    except urllib.error.HTTPError as e:
        print("Site hatası:", e.code, e.read().decode(errors="replace")[:300])
        raise


async def dinle(mmsiler):
    bulunan = {}
    async with websockets.connect(WS_URL, open_timeout=30, max_size=2**22) as ws:
        await ws.send(json.dumps({
            "APIKey": KEY,
            "BoundingBoxes": [[[-90, -180], [90, 180]]],
            "FiltersShipMMSI": mmsiler[:50],
            "FilterMessageTypes": ["PositionReport"],
        }))
        bitis = time.time() + SURE
        while time.time() < bitis:
            try:
                ham = await asyncio.wait_for(ws.recv(), timeout=max(1, bitis - time.time()))
            except asyncio.TimeoutError:
                break
            except websockets.exceptions.ConnectionClosed:
                print("Sunucu bağlantıyı kapattı."); break
            j = json.loads(ham)
            if "error" in j:
                print("AISStream hatası:", j["error"]); break
            md = j.get("MetaData") or j.get("Metadata") or {}
            pr = (j.get("Message") or {}).get("PositionReport")
            mm = str(md.get("MMSI", ""))
            if not pr or mm not in mmsiler:
                continue
            lat, lon = pr.get("Latitude"), pr.get("Longitude")
            if lat is None or lon is None or abs(lat) > 90 or abs(lon) > 180:
                continue
            z = str(md.get("time_utc", ""))[:19].replace(" ", "T")
            z = z + "Z" if len(z) == 19 else time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            h = pr.get("TrueHeading")
            bulunan[mm] = {"lat": lat, "lon": lon, "sog": pr.get("Sog"), "cog": pr.get("Cog"),
                           "hdg": h if isinstance(h, int) and 0 <= h < 360 else None, "zaman": z}
    return bulunan


async def tani(mmsiler):
    """Hiç gemi bulunmadıysa: akış çalışıyor mu, Türkiye çevresinde kaç mesaj geliyor diye 15 sn bakar."""
    toplam, gemiler = 0, set()
    try:
        async with websockets.connect(WS_URL, open_timeout=30, max_size=2**22) as ws:
            await ws.send(json.dumps({"APIKey": KEY, "BoundingBoxes": [[[34, 25], [43, 45]]],
                                      "FilterMessageTypes": ["PositionReport"]}))
            bitis = time.time() + 15
            while time.time() < bitis:
                try:
                    j = json.loads(await asyncio.wait_for(ws.recv(), timeout=max(1, bitis - time.time())))
                except (asyncio.TimeoutError, websockets.exceptions.ConnectionClosed):
                    break
                if "error" in j:
                    print("TANI: AISStream hatası:", j["error"]); return
                toplam += 1
                gemiler.add(str((j.get("MetaData") or j.get("Metadata") or {}).get("MMSI", "")))
    except Exception as e:
        print("TANI: bağlantı hatası:", repr(e)); return
    print(f"TANI: Türkiye çevresinde 15 sn'de {toplam} mesaj, {len(gemiler)} farklı gemi geldi.")
    print("TANI: akış", "ÇALIŞIYOR (izlenen gemiler kapsama dışı ya da sinyal yaymıyor olabilir)." if toplam else "BOŞ (anahtar ya da servis sorunu olabilir).")


def main():
    mmsiler = [str(x) for x in site_istek("gemi-mmsi")["mmsi"]]
    print("İzlenen MMSI:", len(mmsiler))
    if not mmsiler:
        sys.exit("Sitede MMSI listesi boş.")
    bulunan, baglandi = {}, False
    for deneme in range(1, 4):
        try:
            bulunan = asyncio.run(dinle(mmsiler)); baglandi = True; break
        except Exception as e:
            print(f"Deneme {deneme}/3 başarısız: {e!r}")
            time.sleep(10)
    if not baglandi:
        print("AISStream'e bağlanılamadı (servis yoğun ya da kapalı olabilir). Sonraki turda yeniden denenecek.")
        return
    print("Konumu alınan gemi:", len(bulunan), list(bulunan))
    if bulunan:
        print("Siteye gönderildi, kabul:", site_istek("gemi-gonder", {"konumlar": bulunan}))
    else:
        print("Bu turda dinlenen gemilerden konum gelmedi (kapsama dışı ya da sinyal yok).")
        asyncio.run(tani(mmsiler))


if __name__ == "__main__":
    main()
