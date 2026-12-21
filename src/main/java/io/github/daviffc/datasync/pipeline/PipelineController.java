package io.github.daviffc.datasync.pipeline;

import io.github.daviffc.datasync.pipeline.definition.PipelineDefinitionParser.Format;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.util.List;

/**
 * Pipelines can be created from JSON or YAML; both are parsed by the same strict parser.
 */
@RestController
@RequestMapping("/api/pipelines")
public class PipelineController {

    static final String APPLICATION_YAML = "application/yaml";

    private final PipelineService service;

    public PipelineController(PipelineService service) {
        this.service = service;
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Pipeline> createFromJson(@RequestBody String body) {
        return created(service.create(body, Format.JSON));
    }

    @PostMapping(consumes = {APPLICATION_YAML, "application/x-yaml", "text/yaml"})
    public ResponseEntity<Pipeline> createFromYaml(@RequestBody String body) {
        return created(service.create(body, Format.YAML));
    }

    @GetMapping
    public List<Pipeline> list() {
        return service.list();
    }

    @GetMapping("/{name}")
    public Pipeline get(@PathVariable String name) {
        return service.get(name);
    }

    private static ResponseEntity<Pipeline> created(Pipeline pipeline) {
        return ResponseEntity.created(URI.create("/api/pipelines/" + pipeline.name())).body(pipeline);
    }
}
