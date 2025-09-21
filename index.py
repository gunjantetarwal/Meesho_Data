"""
Meesho Agentic AI Framework - End-to-End Pipeline
This code demonstrates a prototype implementation of Meesho's multi-agent AI system
for social commerce optimization and seller forecasting, now with vernacular support.
"""

import pandas as pd
import numpy as np
import json
import time
from datetime import datetime, timedelta
from typing import Dict, List, Any
# Mock external libraries for environments where they might not be installed
try:
    from kafka import KafkaProducer
except ImportError:
    class KafkaProducer:
        def __init__(self, *args, **kwargs): pass
        def send(self, *args, **kwargs): pass
try:
    from transformers import XLMRobertaTokenizer, XLMRobertaModel
except ImportError:
    XLMRobertaTokenizer, XLMRobertaModel = None, None
try:
    from sentence_transformers import SentenceTransformer
except ImportError:
    SentenceTransformer = None
try:
    import torch
except ImportError:
    torch = None
try:
    from fbprophet import Prophet
except ImportError:
    Prophet = None
try:
    import redis
except ImportError:
    class Redis:
        def __init__(self, *args, **kwargs):
            self._data = {}
        def set(self, key, value):
            self._data[key] = value
        def get(self, key):
            return self._data.get(key)
    redis.Redis = Redis

import warnings
warnings.filterwarnings('ignore')

# ==============================
# 1. DATA INGESTION PIPELINE
# ==============================

class DataIngestionPipeline:
    """
    Handles data ingestion from both public sources and Meesho's internal data sources
    """
    def __init__(self):
        self.kafka_producer = KafkaProducer(
            bootstrap_servers='localhost:9092',
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        self.redis_client = redis.Redis(host='localhost', port=6379, db=0)

    def ingest_public_social_data(self):
        """ Ingest sample public social media data for demonstration """
        print("Ingesting public social data...")
        public_data = [
            {"text": "Beautiful handcrafted Kurtis trending in Jaipur", "lang": "hi", "platform": "instagram", "likes": 450, "shares": 120},
            {"text": "Traditional Bengali sarees getting popular among young women", "lang": "bn", "platform": "facebook", "likes": 890, "shares": 210},
        ]
        for data in public_data:
            self.kafka_producer.send('social_media_stream', value=data)
            time.sleep(0.1)
        print(f"Ingested {len(public_data)} public social media records")

    def ingest_meesho_internal_data(self):
        """ Simulate ingestion of Meesho's internal data """
        print("Ingesting Meesho internal data...")
        # ### MODIFICATION: Added 'primary_language' to seller_data ###
        seller_data = [
            {"seller_id": "S1001", "category": "fashion", "rating": 4.5, "total_sales": 12450, "location": "Delhi", "primary_language": "hi"},
            {"seller_id": "S1002", "category": "home_decor", "rating": 4.2, "total_sales": 8560, "location": "Mumbai", "primary_language": "en"},
            {"seller_id": "S1003", "category": "beauty", "rating": 4.7, "total_sales": 15600, "location": "Bangalore", "primary_language": "en"},
            {"seller_id": "S1004", "category": "jewelry", "rating": 4.3, "total_sales": 9200, "location": "Kolkata", "primary_language": "bn"},
            {"seller_id": "S1005", "category": "handicrafts", "rating": 4.8, "total_sales": 11200, "location": "Jaipur", "primary_language": "hi"}
        ]
        product_data = [
            {"product_id": "P2001", "seller_id": "S1001", "category": "fashion", "price": 899, "units_sold": 245},
            {"product_id": "P2004", "seller_id": "S1003", "category": "beauty", "price": 499, "units_sold": 320},
        ]
        transaction_data = []
        base_date = datetime.now() - timedelta(days=90)
        for i in range(1000):
            transaction_date = base_date + timedelta(days=np.random.randint(0, 90))
            product = np.random.choice(product_data)
            transaction_data.append({
                "transaction_id": f"T{3000 + i}", "product_id": product["product_id"], "seller_id": product["seller_id"],
                "sale_date": transaction_date.strftime("%Y-%m-%d"), "quantity": np.random.randint(1, 4), "price": product["price"],
                "customer_location": np.random.choice(["Delhi", "Mumbai", "Bangalore", "Kolkata"])
            })
        self.redis_client.set("seller_data", json.dumps(seller_data))
        self.redis_client.set("product_data", json.dumps(product_data))
        self.redis_client.set("transaction_data", json.dumps(transaction_data))
        print(f"Ingested {len(seller_data)} seller records, {len(product_data)} product records, and {len(transaction_data)} transaction records")

    def ingest_influencer_data(self):
        """ Ingest influencer data """
        print("Ingesting influencer data...")
        influencer_data = [
            {"influencer_id": "I5001", "platform": "instagram", "followers": 45000, "engagement_rate": 4.8, "categories": ["fashion", "lifestyle"], "primary_language": "hi", "location": "Delhi"},
            {"influencer_id": "I5004", "platform": "facebook", "followers": 95000, "engagement_rate": 6.3, "categories": ["jewelry", "fashion"], "primary_language": "bn", "location": "Kolkata"},
        ]
        self.redis_client.set("influencer_data", json.dumps(influencer_data))
        print(f"Ingested {len(influencer_data)} influencer records")

# ==============================
# 2. AGENTIC AI FRAMEWORK
# ==============================

class SocialListeningAgent:
    def __init__(self):
        if XLMRobertaTokenizer:
            self.tokenizer = XLMRobertaTokenizer.from_pretrained('xlm-roberta-base')
            self.model = XLMRobertaModel.from_pretrained('xlm-roberta-base')
        self.trends_cache = []
    def process_social_data(self, social_data):
        print("SocialListeningAgent: Processing social data for trends...")
        trends = []
        # Mocking processing if libraries are not available
        for data in social_data:
            trends.append({
                'text': data['text'], 'language': data['lang'], 'platform': data['platform'],
                'engagement': data['likes'] + data['shares'] * 2, 'timestamp': datetime.now().isoformat()
            })
        self.trends_cache.extend(trends)
        return trends

class InfluencerMatchingAgent:
    def __init__(self):
        if SentenceTransformer:
            self.sbert_model = SentenceTransformer('all-MiniLM-L6-v2')
    def match_influencers_to_sellers(self, seller_data, influencer_data, trends):
        print("InfluencerMatchingAgent: Finding optimal influencer-seller matches...")
        matches = []
        for seller in seller_data:
            for influencer in influencer_data:
                if any(cat in influencer['categories'] for cat in [seller['category']]):
                     matches.append({
                        'seller_id': seller['seller_id'], 'influencer_id': influencer['influencer_id'],
                        'match_score': np.random.uniform(0.7, 0.95), 'categories': seller['category']
                    })
        matches.sort(key=lambda x: x['match_score'], reverse=True)
        return matches[:5]

class ContentOptimizationAgent:
    def generate_content_recommendations(self, matches, trends):
        print("ContentOptimizationAgent: Generating content recommendations...")
        recommendations = []
        for match in matches:
            if trends:
                top_trend = trends[0]
                recommendations.append({
                    'seller_id': match['seller_id'], 'influencer_id': match['influencer_id'],
                    'trend_text': top_trend['text'],
                    'content_ideas': [f"Create a video about '{top_trend['text']}'"]
                })
        return recommendations

class ViralityPredictionAgent:
    def predict_virality(self, content_recommendations):
        print("ViralityPredictionAgent: Predicting content virality...")
        viral_predictions = []
        for content in content_recommendations:
            virality_score = np.random.uniform(0.3, 0.95)
            viral_predictions.append({
                'seller_id': content['seller_id'], 'influencer_id': content['influencer_id'],
                'virality_score': float(virality_score), 'go_viral': virality_score > 0.65
            })
        return viral_predictions

class SellerForecastingAgent:
    def forecast_seller_demand(self, seller_data, transaction_data):
        print("SellerForecastingAgent: Generating demand forecasts...")
        forecasts = {}
        for seller in seller_data:
            forecasts[seller['seller_id']] = {
                'avg_forecast': np.random.uniform(seller['total_sales']/90 * 0.8, seller['total_sales']/90 * 1.2)
            }
        return forecasts

class CampaignManagementAgent:
    def optimize_campaigns(self, viral_predictions):
        print("CampaignManagementAgent: Optimizing campaign allocation...")
        campaigns = []
        total_budget = 10000
        viral_preds = [p for p in viral_predictions if p['go_viral']]
        total_score = sum(p['virality_score'] for p in viral_preds)
        if total_score == 0: return []
        for prediction in viral_preds:
            campaigns.append({
                'seller_id': prediction['seller_id'], 'influencer_id': prediction['influencer_id'],
                'allocated_budget': round(float((prediction['virality_score'] / total_score) * total_budget), 2),
            })
        return campaigns

class SupportAgent:
    def generate_support_recommendations(self, seller_data, forecasts):
        print("SupportAgent: Generating seller support recommendations...")
        recommendations = []
        for seller in seller_data:
            seller_id, forecast = seller['seller_id'], forecasts.get(seller['seller_id'], {})
            if 'avg_forecast' in forecast:
                current_avg, forecast_avg = seller['total_sales'] / 90, forecast['avg_forecast']
                message = "Sales forecast is stable. Maintain current business operations."
                if forecast_avg > current_avg * 1.2:
                    message = f"Expected sales increase of {round((forecast_avg/current_avg - 1) * 100, 1)}%. Consider increasing inventory."
                elif forecast_avg < current_avg * 0.8:
                    message = f"Expected sales decrease of {round((1 - forecast_avg/current_avg) * 100, 1)}%. Consider promotional activities."
                recommendations.append({'seller_id': seller_id, 'message_en': message})
        return recommendations

# ### NEW AGENT: VERNACULAR SUPPORT AGENT ###
class VernacularSupportAgent:
    """
    Translates English recommendations into the seller's preferred vernacular language.
    In a real system, this would use a sophisticated model like Helsinki-NLP or Google Translate API.
    """
    def __init__(self):
        # Mock translation dictionary for demonstration
        self.translation_dict = {
            "hi": {
                "Expected sales increase": "बिक्री में अपेक्षित वृद्धि",
                "Consider increasing inventory": "इन्वेंट्री बढ़ाने पर विचार करें",
                "Expected sales decrease": "बिक्री में अपेक्षित कमी",
                "Consider promotional activities": "प्रचार गतिविधियों पर विचार करें",
                "Sales forecast is stable": "बिक्री का पूर्वानुमान स्थिर है",
                "Maintain current business operations": "वर्तमान व्यावसायिक संचालन बनाए रखें"
            },
            "bn": {
                "Expected sales increase": "বিক্রয় বৃদ্ধির প্রত্যাশা",
                "Consider increasing inventory": "ইনভেন্টরি বাড়ানোর কথা বিবেচনা করুন",
                "Expected sales decrease": "বিক্রয় হ্রাসের প্রত্যাশা",
                "Consider promotional activities": "প্রচারমূলক কার্যকলাপ বিবেচনা করুন",
                "Sales forecast is stable": "বিক্রয়ের পূর্বাভাস স্থিতিশীল",
                "Maintain current business operations": "বর্তমান ব্যবসায়িক কার্যক্রম বজায় রাখুন"
            }
        }

    def translate_recommendations(self, recommendations: List[Dict], seller_data: List[Dict]) -> List[Dict]:
        """Translates recommendations to the seller's primary language."""
        print("VernacularSupportAgent: Translating recommendations...")

        seller_lang_map = {seller['seller_id']: seller['primary_language'] for seller in seller_data}
        translated_recommendations = []

        for rec in recommendations:
            seller_id = rec['seller_id']
            lang = seller_lang_map.get(seller_id, 'en') # Default to English
            message_en = rec['message_en']

            translated_message = message_en # Start with the original English message

            if lang in self.translation_dict:
                # Simple keyword-based translation for this prototype
                for eng_phrase, translated_phrase in self.translation_dict[lang].items():
                    if eng_phrase in message_en:
                        translated_message = message_en.replace(eng_phrase, translated_phrase)
                        break # Replace the first matching phrase

            rec['message_vernacular'] = translated_message
            rec['language'] = lang
            translated_recommendations.append(rec)

        return translated_recommendations

# ==============================
# 3. CENTRAL ORCHESTRATOR
# ==============================

class CentralOrchestrator:
    def __init__(self):
        self.data_pipeline = DataIngestionPipeline()
        self.social_agent = SocialListeningAgent()
        self.influencer_agent = InfluencerMatchingAgent()
        self.content_agent = ContentOptimizationAgent()
        self.virality_agent = ViralityPredictionAgent()
        self.forecasting_agent = SellerForecastingAgent()
        self.campaign_agent = CampaignManagementAgent()
        self.support_agent = SupportAgent()
        # ### MODIFICATION: Instantiate the new agent ###
        self.vernacular_agent = VernacularSupportAgent()

    def run_full_pipeline(self):
        print("="*60 + "\nMeesho Agentic AI Framework - Pipeline Execution\n" + "="*60)
        # Step 1: Ingest data
        print("\n1. DATA INGESTION\n" + "-"*30)
        self.data_pipeline.ingest_public_social_data()
        self.data_pipeline.ingest_meesho_internal_data()
        self.data_pipeline.ingest_influencer_data()

        seller_data = json.loads(self.data_pipeline.redis_client.get("seller_data"))
        transaction_data = json.loads(self.data_pipeline.redis_client.get("transaction_data"))
        influencer_data = json.loads(self.data_pipeline.redis_client.get("influencer_data"))
        social_data = [
            {"text": "Beautiful handcrafted Kurtis trending in Jaipur", "lang": "hi", "platform": "instagram", "likes": 450, "shares": 120},
            {"text": "Traditional Bengali sarees getting popular", "lang": "bn", "platform": "facebook", "likes": 890, "shares": 210},
        ]

        # Step 2: Social listening
        print("\n2. SOCIAL LISTENING & TREND PREDICTION\n" + "-"*30)
        trends = self.social_agent.process_social_data(social_data)
        print(f"Identified {len(trends)} emerging trends")

        # Step 3: Influencer matching
        print("\n3. INFLUENCER MATCHING\n" + "-"*30)
        matches = self.influencer_agent.match_influencers_to_sellers(seller_data, influencer_data, trends)
        print(f"Generated {len(matches)} seller-influencer matches")

        # Step 4: Content optimization
        print("\n4. CONTENT OPTIMIZATION\n" + "-"*30)
        content_recommendations = self.content_agent.generate_content_recommendations(matches, trends)
        print(f"Created {len(content_recommendations)} content recommendations")

        # Step 5: Virality prediction
        print("\n5. VIRALITY PREDICTION\n" + "-"*30)
        viral_predictions = self.virality_agent.predict_virality(content_recommendations)
        viral_count = sum(1 for p in viral_predictions if p['go_viral'])
        print(f"Predicted {viral_count} content pieces with high virality potential")

        # Step 6: Seller forecasting
        print("\n6. SELLER FORECASTING\n" + "-"*30)
        forecasts = self.forecasting_agent.forecast_seller_demand(seller_data, transaction_data)
        print(f"Generated forecasts for {len(forecasts)} sellers")

        # Step 7: Campaign management
        print("\n7. CAMPAIGN MANAGEMENT\n" + "-"*30)
        campaigns = self.campaign_agent.optimize_campaigns(viral_predictions)
        total_budget = sum(c['allocated_budget'] for c in campaigns)
        print(f"Optimized {len(campaigns)} campaigns with total budget of ₹{total_budget:,.2f}")

        # Step 8: Support recommendations (English)
        print("\n8. SUPPORT RECOMMENDATIONS\n" + "-"*30)
        support_recommendations = self.support_agent.generate_support_recommendations(seller_data, forecasts)
        print(f"Generated {len(support_recommendations)} support recommendations for sellers")

        # ### NEW STEP 9: Vernacular Translation ###
        print("\n9. VERNACULAR LANGUAGE SUPPORT\n" + "-"*30)
        final_recommendations = self.vernacular_agent.translate_recommendations(support_recommendations, seller_data)
        print(f"Translated {len(final_recommendations)} recommendations into vernacular languages")

        results = {
            'timestamp': datetime.now().isoformat(),
            'trends_identified': len(trends),
            'influencer_matches': len(matches),
            'viral_predictions': viral_count,
            'seller_forecasts': len(forecasts),
            'campaigns_optimized': len(campaigns),
            'final_recommendations': len(final_recommendations),
            'sample_match': matches[0] if matches else None,
            'sample_campaign': campaigns[0] if campaigns else None,
            'sample_final_recommendation': final_recommendations[0] if final_recommendations else None
        }
        print("\n" + "="*60 + "\nPIPELINE EXECUTION COMPLETE\n" + "="*60)
        return results

# ==============================
# 4. EXECUTION
# ==============================

if __name__ == "__main__":
    orchestrator = CentralOrchestrator()
    results = orchestrator.run_full_pipeline()

    print("\nSUMMARY RESULTS:")
    print(f"- Identified {results['trends_identified']} emerging trends")
    print(f"- Generated {results['influencer_matches']} seller-influencer matches")
    print(f"- Predicted {results['viral_predictions']} content pieces with high virality potential")
    print(f"- Generated forecasts for {results['seller_forecasts']} sellers")
    print(f"- Optimized {results['campaigns_optimized']} campaigns")
    print(f"- Created and translated {results['final_recommendations']} final support recommendations")

    print("\nSAMPLE MATCH:")
    print(json.dumps(results['sample_match'], indent=2))

    print("\nSAMPLE CAMPAIGN:")
    print(json.dumps(results['sample_campaign'], indent=2))

    print("\nSAMPLE FINAL RECOMMENDATION (WITH VERNACULAR SUPPORT):")
    print(json.dumps(results['sample_final_recommendation'], indent=2, ensure_ascii=False))
