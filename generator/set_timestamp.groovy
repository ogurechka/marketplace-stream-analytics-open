import groovy.json.JsonSlurper
import groovy.json.JsonOutput
import java.time.Instant
import org.apache.nifi.processor.io.StreamCallback

def flowFile = session.get()
if (flowFile == null) return

def sentAt = Instant.now().toString()

flowFile = session.write(flowFile, {
    inputStream, outputStream ->

    def records = new JsonSlurper().parse(inputStream)

    records.each { record ->
        record.sent_at = sentAt
    }

    outputStream.write(
        JsonOutput.toJson(records).getBytes("UTF-8")
    )

} as StreamCallback)

flowFile = session.putAttribute(
    flowFile, "sent_at", sentAt
)

session.transfer(flowFile, REL_SUCCESS)
