package io.github.daviffc.datasync.pipeline;

import io.github.daviffc.datasync.pipeline.definition.PipelineDefinition;
import io.github.daviffc.datasync.pipeline.definition.PipelineDefinitionParser;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class PipelineService {

    private final PipelineRepository repository;
    private final PipelineDefinitionParser parser;

    public PipelineService(PipelineRepository repository, PipelineDefinitionParser parser) {
        this.repository = repository;
        this.parser = parser;
    }

    public Pipeline create(String content, PipelineDefinitionParser.Format format) {
        return create(parser.parse(content, format));
    }

    public Pipeline create(PipelineDefinition definition) {
        parser.validate(definition);
        try {
            return repository.insert(definition);
        } catch (DuplicateKeyException e) {
            throw new PipelineAlreadyExistsException(definition.name());
        }
    }

    public List<Pipeline> list() {
        return repository.findAll();
    }

    public Pipeline get(String name) {
        return repository.findByName(name).orElseThrow(() -> new PipelineNotFoundException(name));
    }
}
