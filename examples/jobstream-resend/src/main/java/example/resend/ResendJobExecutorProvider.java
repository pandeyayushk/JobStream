package example.resend;

import io.github.pandeyayushk.jobstream.executor.JobExecutorProvider;
import io.github.pandeyayushk.jobstream.executor.JobExecutorRegistration;
import io.github.pandeyayushk.jobstream.executor.JobInputField;
import io.github.pandeyayushk.jobstream.executor.JobInputType;
import io.github.pandeyayushk.jobstream.executor.JobTypeDefinition;

import java.util.Collection;
import java.util.List;

/** ServiceLoader provider registering the example's application-owned email Job handler. */
public final class ResendJobExecutorProvider implements JobExecutorProvider {
    @Override
    public Collection<JobExecutorRegistration> executors() {
        JobTypeDefinition form = new JobTypeDefinition(
                "email.send",
                "Send Email",
                "Send one transactional email using the configured Resend sender.",
                List.of(
                        new JobInputField("to", "Recipient email", JobInputType.TEXT, true,
                                null, "Enter one recipient email address."),
                        new JobInputField("subject", "Subject", JobInputType.TEXT, true,
                                null, "Enter the subject line."),
                        new JobInputField("text", "Plain-text content (optional)", JobInputType.MULTILINE, false,
                                null, "Provide this or HTML content; both are allowed."),
                        new JobInputField("html", "HTML content (optional)", JobInputType.MULTILINE, false,
                                null, "Provide this or plain-text content; at least one is required.")
                ));
        return List.of(new JobExecutorRegistration("email.send", new ResendEmailExecutor(), form));
    }
}
