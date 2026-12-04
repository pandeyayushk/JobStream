package io.github.pandeyayushk.jobstream.executor;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;

/** Display and optional payload prompt metadata for an application Job type. */
public record JobTypeDefinition(String jobType, String displayName, String description,
                                List<JobInputField> fields) {
    public JobTypeDefinition {
        if (jobType == null || jobType.isBlank()) throw new IllegalArgumentException("Job type cannot be blank");
        if (displayName == null || displayName.isBlank()) {
            throw new IllegalArgumentException("Job type display name cannot be blank");
        }
        description = description == null ? "" : description;
        fields = List.copyOf(Objects.requireNonNull(fields, "Input fields cannot be null"));
        HashSet<String> keys = new HashSet<>();
        for (JobInputField field : fields) {
            Objects.requireNonNull(field, "Input field cannot be null");
            if (!keys.add(field.key())) throw new IllegalArgumentException("Duplicate input field key: " + field.key());
        }
    }

    public JobTypeDefinition(String jobType, String displayName, String description) {
        this(jobType, displayName, description, List.of());
    }
}
