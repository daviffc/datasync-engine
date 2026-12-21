package io.github.daviffc.datasync.pipeline;

import io.github.daviffc.datasync.pipeline.definition.PipelineDefinition;
import io.github.daviffc.datasync.pipeline.definition.PipelineDefinitionParser;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class PipelineService {

    private final PipelineRepository repository;
    private final PipelineDefinitionParser parser;
    private final ApplicationEventPublisher events;

    public PipelineService(PipelineRepository repository, PipelineDefinitionParser parser, ApplicationEventPublisher events) {
        this.repository = repository;
        this.parser = parser;
        this.events = events;
    }

    public Pipeline create(String content, PipelineDefinitionParser.Format format) {
        return create(parser.parse(content, format));
    }

    public Pipeline create(PipelineDefinition definition) {
        parser.validate(definition);
        Pipeline pipeline;
        try {
            pipeline = repository.insert(definition);
        } catch (DuplicateKeyException e) {
            throw new PipelineAlreadyExistsException(definition.name());
        }
        events.publishEvent(new PipelineCreatedEvent(pipeline));
        return pipeline;
    }

    public List<Pipeline> list() {
        return repository.findAll();
    }

    public Pipeline get(String name) {
        return repository.findByName(name).orElseThrow(() -> new PipelineNotFoundException(name));
    }
}
