import groovy.json.JsonOutput
import org.apache.nifi.processor.io.OutputStreamCallback
import java.time.Instant
import java.util.Random

def trigger = session.get()
if (trigger == null) return

// 1. Параметры эксперимента
def profile = trigger.getAttribute("load_profile")
def runId = profile + "-" + trigger.getAttribute("uuid")

def random = new Random(42)
def batchSize = 10
def startTime = Instant.parse("2026-01-05T00:00:00Z")

// 2. Контролируемые сценарии спроса
def products = [
    [
        id: "P001",
        category: "electronics",
        demand: [50, 50, 50, 50, 50]
    ],
    [
        id: "P002",
        category: "electronics",
        demand: [20, 35, 50, 65, 80]
    ],
    [
        id: "P003",
        category: "clothing",
        demand: [80, 65, 50, 35, 20]
    ],
    [
        id: "P004",
        category: "home",
        demand: [35, 35, 110, 35, 35]
    ]
]

def events = []

// 3. Формирование событий за пять недель
(0..<5).each { week ->

    products.each { product ->

        int count = product.demand[week]

        count.times { i ->

            long offset = week * 604800L +
                Math.floorDiv(i * 604800L, (long) count)

            def event = [
                product_id: product.id,
                seller_id: "SELLER-001",
                product_category: product.category,
                quantity: 1,
                price: BigDecimal.valueOf(
                    10000L + random.nextInt(90001), 2
                ),
                event_time: startTime.plusSeconds(offset).toString()
            ]

            events.add(event)
        }
    }
}

// 4. Хронологическая сортировка
events.sort { a, b ->
    def comparison = a.event_time <=> b.event_time

    comparison != 0 ?
        comparison :
        (a.product_id <=> b.product_id)
}

// 5. Идентификаторы и метаданные эксперимента
events.eachWithIndex { event, index ->

    event.event_id = String.format("EVT-%06d", index + 1)
    event.order_id = String.format("ORD-%06d", index + 1)
    event.run_id = runId
    event.load_profile = profile
}

// 6. Разделение на пакеты по 10 событий
events.collate(batchSize).eachWithIndex { records, index ->

    def batch = session.create(trigger)

    def json = JsonOutput.toJson(records)

    batch = session.write(batch, { outputStream ->
        outputStream.write(json.getBytes("UTF-8"))
    } as OutputStreamCallback)

    batch = session.putAllAttributes(batch, [
        "run_id": runId,
        "load_profile": profile,
        "batch_index": (index + 1).toString(),
        "event_count": records.size().toString(),
        "mime.type": "application/json",
        "filename": "batch-${index + 1}.json".toString()
    ])

    session.transfer(batch, REL_SUCCESS)
}

// 7. Удаление управляющего FlowFile
session.remove(trigger)
