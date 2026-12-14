
import groovy.json.JsonOutput
import java.time.Instant
import org.apache.nifi.processor.io.OutputStreamCallback

def trigger = session.get()
if (!trigger) return

def runId = "QUALITY-" + trigger.getAttribute("uuid")
def timestamp = Instant.now().toString()

def valid = []
def messages = []

// 10 valid unique events
(1..10).each { i ->

    def event = [
        event_id: "QUALITY-EVT-${i}".toString(),
        order_id: "QUALITY-ORD-${i}".toString(),
        product_id: i <= 6 ? "TEST-P001" : "TEST-P002",
        seller_id: "TEST-SELLER",
        product_category: "test",
        quantity: 1,
        price: i <= 6 ? 100.00 : 200.00,
        event_time: "2026-01-05T12:00:00Z",
        sent_at: timestamp,
        run_id: runId,
        load_profile: "LOW"
    ]

    valid.add(event)

    messages.add([
        body: JsonOutput.toJson(event),
        testCase: "VALID"
    ])
}

// Invalid events
def defects = [
    [name: "NEGATIVE_PRICE", changes: [price: -100]],
    [name: "ZERO_PRICE", changes: [price: 0]],
    [name: "NEGATIVE_QUANTITY", changes: [quantity: -1]],
    [name: "ZERO_QUANTITY", changes: [quantity: 0]],
    [name: "MISSING_ORDER_ID", changes: [order_id: null]],
    [name: "INVALID_TIMESTAMP", changes: [event_time: "invalid-date"]]
]

defects.eachWithIndex { defect, i ->

    def event = new LinkedHashMap(valid[0])

    event.event_id = "INVALID-EVT-${i + 1}".toString()
    event.putAll(defect.changes)

    messages.add([
        body: JsonOutput.toJson(event),
        testCase: defect.name
    ])
}

// Malformed JSON
messages.add([
    body: '{"run_id":"' + runId + '","broken":',
    testCase: "MALFORMED_JSON"
])

// Duplicate events
valid.take(2).each { event ->

    messages.add([
        body: JsonOutput.toJson(event),
        testCase: "DUPLICATE"
    ])
}

// Create one FlowFile per Kafka message
def generated = []

messages.eachWithIndex { message, i ->

    def ff = session.create(trigger)

    ff = session.write(ff, { out ->
        out.write(message.body.getBytes("UTF-8"))
    } as OutputStreamCallback)

    ff = session.putAllAttributes(ff, [
        "run_id": runId,
        "load_profile": "LOW",
        "test_case": message.testCase.toString(),
        "test_number": (i + 1).toString(),
        "mime.type": "application/json"
    ])

    generated.add(ff)
}

session.transfer(generated, REL_SUCCESS)
session.remove(trigger)
