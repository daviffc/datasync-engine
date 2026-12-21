package io.github.daviffc.datasync.run;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.util.List;

@RestController
public class RunController {

    private final RunService runs;

    public RunController(RunService runs) {
        this.runs = runs;
    }

    /** Starts a run in the background: 202 with the RUNNING run, 409 if one is already active. */
    @PostMapping("/api/pipelines/{name}/runs")
    public ResponseEntity<Run> trigger(@PathVariable String name) {
        Run run = runs.trigger(name, RunTrigger.MANUAL);
        return ResponseEntity.accepted().location(URI.create("/api/runs/" + run.id())).body(run);
    }

    @GetMapping("/api/pipelines/{name}/runs")
    public List<Run> history(@PathVariable String name, @RequestParam(defaultValue = "20") int limit) {
        return runs.history(name, limit);
    }

    @GetMapping("/api/runs/{id}")
    public Run get(@PathVariable long id) {
        return runs.get(id);
    }
}
