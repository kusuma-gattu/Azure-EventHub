"""
Azure Event Hub Producer
This script generates mock Starbucks order data and sends it to Azure Event Hub.
"""

# Required Python packages:
# pip install faker
# pip install azure-eventhub

import json
import time
import random
import logging
import os
from datetime import datetime
from azure.eventhub import EventHubProducerClient, EventData
from azure.eventhub.exceptions import EventHubError
from faker import Faker

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Azure Event Hub Configuration
# Replace these with your own values or use environment variables
CONNECTION_STR = os.environ["EVENT_HUB_CONNECTION_STRING"]
EVENT_HUB_NAME = os.environ["EVENT_HUB_NAME"]

# Initialize the Faker library to generate realistic mock data
fake = Faker()

# List of sample Starbucks products for order generation
STARBUCKS_PRODUCTS = [
    "Caffe Americano", "Caffe Latte", "Cappuccino", "Espresso", "Flat White",
    "Caramel Macchiato", "Mocha", "Iced Coffee", "Iced Latte", "Cold Brew",
    "Pumpkin Spice Latte", "Matcha Green Tea Latte", "Frappuccino",
    "Vanilla Latte", "Hazelnut Latte", "White Chocolate Mocha", "Chai Latte"
]

# Payment methods for orders
PAYMENT_METHODS = ["Credit Card", "Debit Card", "Mobile Payment", "Cash", "Gift Card"]


def create_mock_order_data():
    """
    Generate realistic mock Starbucks order data.
    
    Returns:
        dict: A dictionary containing order details including:
            - order_id: Unique order identifier
            - store_id: Store identifier
            - store_location: City and country information
            - customer_id: Customer identifier
            - order_details: List of products with quantities and prices
            - order_total: Total order amount
            - payment_method: Payment method used
            - timestamp: Order timestamp
    """
    # Generate 1-3 items per order
    num_items = random.randint(1, 3)
    order_details = []
    total_amount = 0
    
    for _ in range(num_items):
        product_name = random.choice(STARBUCKS_PRODUCTS)
        quantity = random.randint(1, 3)
        price = round(random.uniform(3.50, 8.99), 2)  # Realistic Starbucks pricing
        
        order_details.append({
            "product_name": product_name,
            "quantity": quantity,
            "unit_price": price,
            "item_total": round(price * quantity, 2)
        })
        total_amount += price * quantity
    
    return {
        "order_id": fake.uuid4(),
        "store_id": fake.uuid4(),
        "store_location": {
            "city": fake.city(),
            "state": fake.state(),
            "country": fake.country(),
            "postal_code": fake.postcode()
        },
        "customer_id": fake.uuid4(),
        "customer_info": {
            "name": fake.name(),
            "email": fake.email(),
            "phone": fake.phone_number()
        },
        "order_details": order_details,
        "order_total": round(total_amount, 2),
        "payment_method": random.choice(PAYMENT_METHODS),
        "order_status": random.choice(["pending", "confirmed", "preparing", "ready"]),
        "timestamp": datetime.now().isoformat(),
        "estimated_pickup": fake.future_datetime(end_date='+1h').isoformat()
    }


def send_orders_data_to_event_hub():
    """
    Main function to send mock Starbucks order data to Azure Event Hub.
    
    This function:
    1. Creates an Event Hub producer client
    2. Generates mock order data continuously
    3. Sends data to Event Hub with proper error handling
    4. Logs all activities and errors
    """
    logger.info("🚀 Starting Event Hub Producer for Starbucks Orders")
    logger.info(f"📡 Event Hub: {EVENT_HUB_NAME}")
    
    # Create a producer client to send messages to the event hub
    try:
        producer = EventHubProducerClient.from_connection_string(
            conn_str=CONNECTION_STR,
            eventhub_name=EVENT_HUB_NAME
        )
        logger.info("✅ Successfully connected to Event Hub")
        
        message_count = 0
        
        while True:
            try:
                # Generate mock data for Starbucks orders
                mock_data = create_mock_order_data()
                message_count += 1
                
                # Convert the mock data to JSON string
                json_data = json.dumps(mock_data, indent=2)
                
                # Create an EventData object with the JSON data
                event_data = EventData(json_data)
                
                # Add custom properties to the event
                event_data.properties = {
                    "order_id": mock_data["order_id"],
                    "store_id": mock_data["store_id"],
                    "order_total": str(mock_data["order_total"]),
                    "payment_method": mock_data["payment_method"],
                    "timestamp": mock_data["timestamp"]
                }
                
                # Send the event to Event Hub using order_id as partition key
                # This ensures orders from the same customer go to the same partition
                producer.send_batch(
                    [event_data], 
                    partition_key=mock_data["order_id"]
                )
                
                logger.info(f"📤 Sent order #{message_count}: {mock_data['order_id']}")
                logger.info(f"   Customer: {mock_data['customer_info']['name']}")
                logger.info(f"   Total: ${mock_data['order_total']}")
                logger.info(f"   Items: {len(mock_data['order_details'])}")
                logger.info(f"   Payment: {mock_data['payment_method']}")
                
                # Wait for 3 seconds before sending the next event
                time.sleep(3)
                
            except EventHubError as e:
                logger.error(f"❌ Event Hub error: {str(e)}")
                logger.info("⏳ Retrying in 5 seconds...")
                time.sleep(5)
                continue
                
            except KeyboardInterrupt:
                logger.info(f"\n🛑 Stopped by user. Total orders sent: {message_count}")
                break
                
            except Exception as e:
                logger.error(f"❌ Unexpected error: {str(e)}")
                logger.info("⏳ Retrying in 5 seconds...")
                time.sleep(5)
                continue
                
    except Exception as e:
        logger.error(f"❌ Failed to connect to Event Hub: {str(e)}")
        return
    finally:
        # Close the producer connection
        if 'producer' in locals():
            producer.close()
            logger.info("🔌 Event Hub producer connection closed")


if __name__ == "__main__":
    """
    Entry point of the script.
    Starts the Event Hub producer to send mock Starbucks order data.
    """
    try:
        send_orders_data_to_event_hub()
    except Exception as e:
        logger.error(f"❌ Fatal error: {str(e)}")
        raise