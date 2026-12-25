package org.mifos.processor.bulk.service;

import static org.mifos.processor.bulk.camel.config.CamelProperties.LOCAL_FILE_PATH;
import static org.mifos.processor.bulk.camel.config.CamelProperties.OVERRIDE_HEADER;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TRANSACTION_LIST;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TRANSACTION_LIST_LENGTH;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.COMPLETED_AMOUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FAILED_AMOUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ONGOING_AMOUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TOTAL_AMOUNT;

import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.databind.SequenceWriter;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.apache.camel.Exchange;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.Amounts;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class FileProcessingRouteService {

    @Autowired
    private CsvMapper csvMapper;

    public void getTxnArray(Exchange exchange) throws IOException {
        BigDecimal failedAmount = BigDecimal.ZERO;
        BigDecimal completedAmount = BigDecimal.ZERO;
        String filename = exchange.getProperty(LOCAL_FILE_PATH, String.class);
        log.debug("Local file path: {}", filename);
        CsvSchema schema = CsvSchema.emptySchema().withHeader();
        FileReader reader = new FileReader(filename);
        MappingIterator<Transaction> readValues = csvMapper.readerWithSchemaFor(Transaction.class).with(schema).readValues(reader);
        List<Transaction> transactionList = new ArrayList<>();
        while (readValues.hasNext()) {
            Transaction current = readValues.next();
            transactionList.add(current);
        }
        reader.close();
        exchange.setProperty(TRANSACTION_LIST, transactionList);
        BigDecimal totalAmount = Amounts.sum(transactionList);
        exchange.setProperty(TRANSACTION_LIST_LENGTH, transactionList.size());
        exchange.setProperty(TOTAL_AMOUNT, totalAmount);
        exchange.setProperty(ONGOING_AMOUNT, totalAmount);
        exchange.setProperty(FAILED_AMOUNT, failedAmount);
        exchange.setProperty(COMPLETED_AMOUNT, completedAmount);
    }

    @SuppressWarnings("unchecked")
    public void updateFile(Exchange exchange) throws IOException {
        String filepath = exchange.getProperty(LOCAL_FILE_PATH, String.class);
        List<Transaction> transactionList = exchange.getProperty(TRANSACTION_LIST, List.class);

        log.info("updateFile() - filepath: {}", filepath);
        log.info("updateFile() - transactionList: {} (size: {})", transactionList != null ? "present" : "NULL",
                transactionList != null ? transactionList.size() : 0);

        // getting header
        // unset was an NPE: the header row is written unless a caller turns it off (PHEE-507)
        Boolean overrideHeader = exchange.getProperty(OVERRIDE_HEADER, Boolean.class);
        CsvSchema csvSchema = csvMapper.schemaFor(Transaction.class);
        if (!Boolean.FALSE.equals(overrideHeader)) {
            csvSchema = csvSchema.withHeader();
        } else {
            csvSchema = csvSchema.withoutHeader();
        }

        File file = new File(filepath);
        // closed on a failed write too
        try (SequenceWriter writer = csvMapper.writerWithSchemaFor(Transaction.class).with(csvSchema).writeValues(file)) {
            if (transactionList != null) {
                for (Transaction transaction : transactionList) {
                    writer.write(transaction);
                }
            }
        }
        log.info("updateFile() - wrote {} transactions to {}", transactionList != null ? transactionList.size() : 0, filepath);
    }
}
