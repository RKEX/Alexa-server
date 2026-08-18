from ytmusicapi import YTMusic

try:
    ytmusic = YTMusic("browser.json")
    print("✅ লগইন তো আগেই সফল! এবার নতুন গান খুঁজছি...\n")
    
    # নতুন দুটি গান সার্চ করছি
    songs_to_search = ["Tum Hi Ho Arijit Singh", "Believer Imagine Dragons"]
    
    for song in songs_to_search:
        search_results = ytmusic.search(song, filter="songs", limit=1)
        if search_results:
            title = search_results[0]['title']
            # আর্টিস্টের নাম বের করা
            artist = search_results[0]['artists'][0]['name'] if search_results[0].get('artists') else "Unknown"
            video_id = search_results[0]['videoId']
            
            print(f"🎵 পাওয়া গেছে: {title} | 🎤 শিল্পী: {artist} | 🔗 Video ID: {video_id}")
        else:
            print(f"⚠️ '{song}' পাওয়া যায়নি!")
            
    print("\n🚀 সব ঠিক থাকলে এবার আমরা মেইন সার্ভারে যাব!")
            
except Exception as e:
    print(f"❌ এরর: {e}")
