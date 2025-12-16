"""
Azure Event Hub Consumer
This script consumes Starbucks order events from Azure Event Hub and process them.
"""

# Required Python packages:
# pip install azure-eventhub

import json
import logging
import os
from datetime import datetime
from azure.eventhub import EventHubConsumerClient
from azure.eventhub.exceptions import EventHubError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Azure Event Hub Configuration
CONNECTION_STR = os.environ["EVENT_HUB_CONNECTION_STRING"]
EVENT_HUB_NAME = os.environ["EVENT_HUB_NAME"]
CONSUMER_GROUP = "$Default"

# Global counters for monitoring
events_processed = 0
total_order_value = 0.0

def on_event(partition_context, event):
    """
    Handle events received from the Event Hub.

    This function is called for each event received from the Event Hub.
    It processes the order data and updates checkpoints.

    Args:
        Partition_context: Context object containing partition information
        event: The event data received from Event Hub
    """
    global events_processed, total_order_value

    try:
        # Extract event information
        partition_id = partition_context.partition_id
        partition_key = event.partition_key
        event_data = event.body_as_str(encoding='UTF-8')
        event_propertities = event.properties
        event_sequence_number = event.sequence_number
        event_offset = event.offset

        # Parse the JSON data
        try:
            order_data = json.loads(event_data)
            events_processed += 1

            # Extract the order information
            order_id = order_data.get('order_id', 'unknown')
            customer_name = order_data.get('customer_info', {}).get('name', 'unknown')
            order_total = order_data.get('order_total', 0)
            payment_method = order_data.get('payment_method', 'unknown')
            order_status = order_data.get('order_status', 'unknown')
            store_location = order_data.get('store_location', {})
            order_details = order_data.get('order_details', {})

            # Update total order value
            total_order_value += float(order_total)

            # Log the received event
            logger.info(f"📥 Received order #{events_processed} from partition: {partition_id}")
            logger.info(f"   Order ID: {order_id}")
            logger.info(f"   Customer: {customer_name}")
            logger.info(f"   Total: ${order_total}")
            logger.info(f"   Payment: {payment_method}")
            logger.info(f"   Status: {order_status}")
            logger.info(f"   Location: {store_location.get('city', 'unknown')}, {store_location.get('country', 'unknown')}")
            logger.info(f"   Items: {len(order_details)}")

            # Log order details
            for i, item in enumerate(order_details, 1):
                logger.info(f"      {i}. {item.get('product_name', 'unknown')} x {item.get('quantity', 1)} - £{item.get('item_total', 0)}")
            
            # Log event metadata
            logger.info(f"  Partition Key: {partition_key}")
            logger.info(f"  Sequence Number: {event_sequence_number}")
            logger.info(f"  Offset: {event_offset}")

            # Log custom propertities if available
            if event_propertities:
                logger.info(f"  Custom Propertities: {dict(event_propertities)}")

            # Process the order (add your business logic here)
            process_order(order_data)

            # Update checkpoint to mark this event as processed
            # This prevents reprocessing the same event if the consumer restarts
            partition_context.update_checkpoint(event)
            logger.info(f"✅ Order {order_id} processed successfully")

        except json.JSONDecodeError as e:
            logger.error(f"❌ Failed to parse JSON event data: {str(e)}")
            logger.error(f"   Raw event data: {event_data}")
            # Still update checkpoint to avoid reprocessing invalid data
            partition_context.update_checkpoint(event)
    
    except Exception as e:
        logger.error(f"❌ Error processing event: {str(e)}")
        # Don't update checkpoint on error to allow reprocessing

def process_order(order_data):
    """
    Process the received order data.

    This function contains the business logic for processing orders.
    You can extend this function to:
    - Save orders to database
    - Send notifications
    - Update inventory
    - Generate reports
    
    Args:
        order_data (dict): the parsed order data from the event
    """
    try:
        order_id = order_data.get('order_id')
        order_total = order_data.get('order_total', 0)
        payment_method = order_data.get('payment_method')

        # Example business logic:
        # 1. Validate order data
        if not order_id or order_total <= 0:
            logger.warning(f"⚠️ Invalid order data: {order_id}")
            return
        
        # 2. Process payment
        logger.info(f"💳 Processing payment of ${order_total} via {payment_method}")

        # 3. Update inventory
        order_details = order_data.get("order_details", [])
        for item in order_details:
            product_name = item.get('product_name')
            quantity = item.get('quantity, 0')
            logger.info(f"📦 Updating inventory: {product_name} (-{quantity})")
        
        # 4. Send confirmation
        customer_name = order_data.get('customer_info', {}).get('name', 'Customer')
        logger.info(f"📧 Sending confirmation to {customer_name}")
    
    except Exception as e:
        logger.error(f"❌ Error in order processing: {str(e)}")


def on_error(partition_context, error):
    """
    Handle errors that occur during event processing.

    Args:
        partition_context: Context object containing partition information
        error: The error that occurred
    """
    logger.error(f"❌ Error on partition {partition_context.partition_id}: {str(error)}")


def on_partition_initialize(partition_context):
    """
    Called when a partition is initialized.
    
    Args:
        partition_context: Context object containing partition information
    """
    logger.info(f"🔄 Partition {partition_context.partition_id} has been initialized")


def on_partition_close(partition_context, reason):
    """
    Called when a partition is closed.
    
    Args:
        partition_context: Context object containing partition information
        reason: Reason for closing the partition
    """
    logger.info(f"🔒 Partition {partition_context.partition_id} closed, reason: {reason}")


def main():
    """
    Main function to start the Event Hub consumer.

    This function:
    1. Creates an Event Hub consumer client
    2. Starts receiving events from all partitions
    3. Handles events using the callback functions
    4. Provides proper error handling and logging
    """

    logger.info("🚀 Starting Event Hub Consumer for Starbucks Orders")
    logger.info(f"📡 Event Hub: {EVENT_HUB_NAME}")
    logger.info(f"👥 Consumer Group: {CONSUMER_GROUP}")

    # Create a consumer client
    try:
        client = EventHubConsumerClient.from_connection_string(
            conn_str=CONNECTION_STR,
            consumer_group=CONSUMER_GROUP,
            eventhub_name=EVENT_HUB_NAME
        )
        logger.info("✅ Successfully connected to Event Hub")

        # Start receiving events
        logger.info("🎧 Starting to receive events...")
        logger.info("   Press Ctrl+C to stop")

        client.receive(
            on_event=on_event,
            on_error=on_error,
            on_partition_initialize=on_partition_initialize,
            on_partition_close=on_partition_close,
            starting_position="-1"  # Start from the beggining of the stream
        )
    
    except KeyboardInterrupt:
        logger.info(f"\n🛑 Receiving stopped by user")
        logger.info(f"📊 Total events processed: {events_processed}")
        logger.info(f"💰 Total order value: ${total_order_value:.2f}")
        
    except EventHubError as e:
        logger.error(f"❌ Event Hub error: {str(e)}")
        
    except Exception as e:
        logger.error(f"❌ Unexpected error: {str(e)}")
        
    finally:
        # Close the client connection
        if 'client' in locals():
            client.close()
            logger.info("🔌 Event Hub consumer connection closed")

if __name__=="__main__":
    """
    Entry point of the script.
    Starts the Event Hub Consumer to process events
    """
    try:
        main()
    except Exception as e:
        logger.error(f"❌ Fatal error: {str(e)}")
        raise
