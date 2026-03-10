package info.softendium.kafkabrowser.controller;

import info.softendium.kafkabrowser.model.KafkaRecord;
import info.softendium.kafkabrowser.service.KafkaBrowserService;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

@Controller
@RequiredArgsConstructor
public class KafkaBrowserController {

    private final KafkaBrowserService kafkaBrowserService;

    @Value("${spring.browser.max-fetch-limit:100}")
    private int maxFetchLimit;

    @GetMapping("/")
    public String index(Model model) throws ExecutionException, InterruptedException {
        model.addAttribute("topics", kafkaBrowserService.listTopics());
        return "index";
    }

    @GetMapping("/topic/{topic}")
    public String viewTopic(@PathVariable String topic,
                            @RequestParam(defaultValue = "10") int limit,
                            @RequestParam(required = false) List<String> before,
                            Model model) {
        limit = Math.min(limit, maxFetchLimit);
        model.addAttribute("topic", topic);
        model.addAttribute("maxFetchLimit", maxFetchLimit);
        Map<Integer, Long> beforeOffsets = null;
        if (before != null && !before.isEmpty()) {
            beforeOffsets = before.stream()
                    .map(s -> s.split(":"))
                    .filter(parts -> parts.length == 2)
                    .collect(Collectors.toMap(
                            parts -> Integer.parseInt(parts[0]),
                            parts -> Long.parseLong(parts[1])
                    ));
        }

        List<KafkaRecord> records = kafkaBrowserService.getRecordsBefore(topic, beforeOffsets, limit);
        model.addAttribute("records", records);

        if (!records.isEmpty()) {
            // Compute pagination token for 'Older' (further back in time)
            // It should be the minimum offset per partition minus something, OR just the min offset found in the list.
            // Actually, for 'Older', we want to see records that have offsets less than what we just saw.
            Map<Integer, Long> minOffsets = records.stream()
                    .collect(Collectors.groupingBy(
                            KafkaRecord::getPartition,
                            Collectors.mapping(KafkaRecord::getOffset, Collectors.minBy(Long::compare))
                    ))
                    .entrySet().stream()
                    .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().orElse(0L)));

            String nextBefore = minOffsets.entrySet().stream()
                    .map(e -> e.getKey() + ":" + e.getValue())
                    .collect(Collectors.joining(","));
            model.addAttribute("nextBefore", nextBefore);
        }

        return "topic";
    }

    @GetMapping("/topic/{topic}/record")
    public String viewRecord(@PathVariable String topic,
                             @RequestParam int partition,
                             @RequestParam long offset,
                             Model model) {
        model.addAttribute("topic", topic);
        kafkaBrowserService.getRecordAt(topic, partition, offset)
                .ifPresent(record -> model.addAttribute("record", record));
        return "record";
    }
}
