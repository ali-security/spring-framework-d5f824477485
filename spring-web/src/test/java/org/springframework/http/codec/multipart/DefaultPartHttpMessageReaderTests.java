/*
 * Copyright 2002-2021 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.springframework.http.codec.multipart;

import java.io.IOException;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import io.netty.buffer.PooledByteBufAllocator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.reactivestreams.Subscription;
import reactor.core.Exceptions;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

import org.springframework.core.codec.DecodingException;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.Resource;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.NettyDataBuffer;
import org.springframework.core.io.buffer.NettyDataBufferFactory;
import org.springframework.core.io.buffer.PooledDataBuffer;
import org.springframework.http.MediaType;
import org.springframework.lang.Nullable;
import org.springframework.web.testfixture.http.server.reactive.MockServerHttpRequest;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Collections.emptyMap;
import static java.util.Collections.singletonMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.springframework.core.ResolvableType.forClass;
import static org.springframework.core.io.buffer.DataBufferUtils.release;

/**
 * @author Arjen Poutsma
 */
public class DefaultPartHttpMessageReaderTests  {

	private static final String LOREM_IPSUM = "Lorem ipsum dolor sit amet, consectetur adipiscing elit. Integer iaculis metus id vestibulum nullam.";

	private static final String MUSPI_MEROL = new StringBuilder(LOREM_IPSUM).reverse().toString();

	private static final int BUFFER_SIZE = 64;

	private final LeakCheckingDataBufferFactory bufferFactory = new LeakCheckingDataBufferFactory();


	/**
	 * Checks that all buffers handed out by {@link #bufferFactory} have been released,
	 * throwing an {@link AssertionError} if not.
	 */
	@AfterEach
	void checkForLeaks() {
		this.bufferFactory.checkForLeaks(Duration.ofSeconds(1));
	}


	@ParameterizedDefaultPartHttpMessageReaderTest
	public void canRead(String displayName, DefaultPartHttpMessageReader reader) {
		assertThat(reader.canRead(forClass(Part.class), MediaType.MULTIPART_FORM_DATA)).isTrue();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void simple(String displayName, DefaultPartHttpMessageReader reader) throws InterruptedException {
		MockServerHttpRequest request = createRequest(
				new ClassPathResource("simple.multipart", getClass()), "simple-boundary");

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		CountDownLatch latch = new CountDownLatch(2);
		StepVerifier.create(result)
				.consumeNextWith(part -> testPart(part, null,
						"This is implicitly typed plain ASCII text.\r\nIt does NOT end with a linebreak.", latch)).as("Part 1")
				.consumeNextWith(part -> testPart(part, null,
						"This is explicitly typed plain ASCII text.\r\nIt DOES end with a linebreak.\r\n", latch)).as("Part 2")
				.verifyComplete();

		latch.await();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void noHeaders(String displayName, DefaultPartHttpMessageReader reader) {
		MockServerHttpRequest request = createRequest(
				new ClassPathResource("no-header.multipart", getClass()), "boundary");
		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

			StepVerifier.create(result)
					.consumeNextWith(part -> {
						assertThat(part.headers()).isEmpty();
						part.content().subscribe(DataBufferUtils::release);
					})
					.verifyComplete();
		}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void bareLineFeedInHeaderValueIsRejected(String displayName, DefaultPartHttpMessageReader reader) {
		String body = "--boundary\r\n" +
				"Content-Disposition: form-data; name=\"test\"\nContent-Type: text/plain\r\n" +
				"\r\n" +
				"content" +
				"\r\n--boundary--\r\n";
		DataBuffer buffer = bufferFactory.wrap(body.getBytes(UTF_8));

		MockServerHttpRequest request = MockServerHttpRequest.post("/")
				.contentType(new MediaType("multipart", "form-data", singletonMap("boundary", "boundary")))
				.body(Flux.just(buffer));

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		StepVerifier.create(result)
				.expectError(DecodingException.class)
				.verify();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void headerLineWithoutColonIsRejected(String displayName, DefaultPartHttpMessageReader reader) {
		String body = "--boundary\r\n" +
				"not-a-header-line\r\n" +
				"\r\n" +
				"content" +
				"\r\n--boundary--\r\n";
		DataBuffer buffer = bufferFactory.wrap(body.getBytes(UTF_8));

		MockServerHttpRequest request = MockServerHttpRequest.post("/")
				.contentType(new MediaType("multipart", "form-data", singletonMap("boundary", "boundary")))
				.body(Flux.just(buffer));

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		StepVerifier.create(result)
				.expectError(DecodingException.class)
				.verify();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void bareCarriageReturnInHeaderValueIsRejected(String displayName, DefaultPartHttpMessageReader reader) {
		String body = "--boundary\r\n" +
				"Content-Disposition: form-data; name=\"test\"\rContent-Type: text/plain\r\n" +
				"\r\n" +
				"content" +
				"\r\n--boundary--\r\n";
		DataBuffer buffer = bufferFactory.wrap(body.getBytes(UTF_8));

		MockServerHttpRequest request = MockServerHttpRequest.post("/")
				.contentType(new MediaType("multipart", "form-data", singletonMap("boundary", "boundary")))
				.body(Flux.just(buffer));

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		StepVerifier.create(result)
				.expectError(DecodingException.class)
				.verify();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void partialBoundaryIsTreatedAsBodyContent(String displayName, DefaultPartHttpMessageReader reader)
			throws InterruptedException {

		MockServerHttpRequest request = createRequest(
				new ClassPathResource("partial-boundary.multipart", getClass()), "boundary");

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		CountDownLatch latch = new CountDownLatch(1);
		StepVerifier.create(result)
				.consumeNextWith(part -> testPart(part, null, "line one\r\n--boundaryXline two\r\nline three", latch))
				.verifyComplete();

		assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void partialBoundarySplitAcrossBuffersIsTreatedAsBodyContent(String displayName,
			DefaultPartHttpMessageReader reader) throws InterruptedException {

		MockServerHttpRequest request = createRequest(
				new ClassPathResource("partial-boundary.multipart", getClass()), "boundary", 1);

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		CountDownLatch latch = new CountDownLatch(1);
		StepVerifier.create(result)
				.consumeNextWith(part -> testPart(part, null, "line one\r\n--boundaryXline two\r\nline three", latch))
				.verifyComplete();

		assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void partialBoundaryInBodyDoesNotStartNewPart(String displayName, DefaultPartHttpMessageReader reader) {
		String body = "--boundary\r\n" +
				"Content-Disposition: form-data; name=\"field\"\r\n" +
				"\r\n" +
				"value\r\n" +
				"--boundaryX\r\n" +
				"Content-Disposition: form-data; name=\"smuggled\"\r\n" +
				"\r\n" +
				"smuggled" +
				"\r\n--boundary--\r\n";
		DataBuffer buffer = bufferFactory.wrap(body.getBytes(UTF_8));

		MockServerHttpRequest request = MockServerHttpRequest.post("/")
				.contentType(new MediaType("multipart", "form-data", singletonMap("boundary", "boundary")))
				.body(Flux.just(buffer));

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		StepVerifier.create(result)
				.consumeNextWith(part -> testBrowserFormField(part, "field", "value\r\n" +
						"--boundaryX\r\n" +
						"Content-Disposition: form-data; name=\"smuggled\"\r\n" +
						"\r\n" +
						"smuggled"))
				.verifyComplete();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void partialBoundaryInPreambleIsIgnored(String displayName, DefaultPartHttpMessageReader reader) {
		String body = "--boundaryX: preamble\r\n" +
				"Content-Disposition: form-data; name=\"smuggled\"\r\n" +
				"\r\n" +
				"smuggled\r\n" +
				"--boundary\r\n" +
				"Content-Disposition: form-data; name=\"field\"\r\n" +
				"\r\n" +
				"value" +
				"\r\n--boundary--\r\n";
		DataBuffer buffer = bufferFactory.wrap(body.getBytes(UTF_8));

		MockServerHttpRequest request = MockServerHttpRequest.post("/")
				.contentType(new MediaType("multipart", "form-data", singletonMap("boundary", "boundary")))
				.body(Flux.just(buffer));

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		StepVerifier.create(result)
				.consumeNextWith(part -> testBrowserFormField(part, "field", "value"))
				.verifyComplete();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void boundarySplitAcrossBuffers(String displayName, DefaultPartHttpMessageReader reader)
			throws InterruptedException {

		// single-byte buffers: the CR LF or -- that follows each boundary spans two buffers
		MockServerHttpRequest request = createRequest(
				new ClassPathResource("simple.multipart", getClass()), "simple-boundary", 1);

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		CountDownLatch latch = new CountDownLatch(2);
		StepVerifier.create(result)
				.consumeNextWith(part -> testPart(part, null,
						"This is implicitly typed plain ASCII text.\r\nIt does NOT end with a linebreak.", latch)).as("Part 1")
				.consumeNextWith(part -> testPart(part, null,
						"This is explicitly typed plain ASCII text.\r\nIt DOES end with a linebreak.\r\n", latch)).as("Part 2")
				.verifyComplete();

		assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void noEndBoundary(String displayName, DefaultPartHttpMessageReader reader) {
		MockServerHttpRequest request = createRequest(
				new ClassPathResource("no-end-boundary.multipart", getClass()), "boundary");

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		StepVerifier.create(result)
				.expectError(DecodingException.class)
				.verify();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void garbage(String displayName, DefaultPartHttpMessageReader reader) {
		MockServerHttpRequest request = createRequest(
				new ClassPathResource("garbage-1.multipart", getClass()), "boundary");

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		StepVerifier.create(result)
				.expectError(DecodingException.class)
				.verify();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void noEndHeader(String displayName, DefaultPartHttpMessageReader reader)  {
		MockServerHttpRequest request = createRequest(
				new ClassPathResource("no-end-header.multipart", getClass()), "boundary");
		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		StepVerifier.create(result)
				.expectError(DecodingException.class)
				.verify();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void noEndBody(String displayName, DefaultPartHttpMessageReader reader) {
		MockServerHttpRequest request = createRequest(
				new ClassPathResource("no-end-body.multipart", getClass()), "boundary");
		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		StepVerifier.create(result)
				.expectError(DecodingException.class)
				.verify();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void cancelPart(String displayName, DefaultPartHttpMessageReader reader) {
		MockServerHttpRequest request = createRequest(
				new ClassPathResource("simple.multipart", getClass()), "simple-boundary");
		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		StepVerifier.create(result)
				.consumeNextWith(part -> part.content().subscribe(DataBufferUtils::release))
				.thenCancel()
				.verify();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void cancelBody(String displayName, DefaultPartHttpMessageReader reader) throws Exception {
		MockServerHttpRequest request = createRequest(
				new ClassPathResource("simple.multipart", getClass()), "simple-boundary");
		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		CountDownLatch latch = new CountDownLatch(1);
		StepVerifier.create(result, 1)
				.consumeNextWith(part -> part.content().subscribe(new CancelSubscriber()))
				.thenRequest(1)
				.consumeNextWith(part -> testPart(part, null,
						"This is explicitly typed plain ASCII text.\r\nIt DOES end with a linebreak.\r\n", latch)).as("Part 2")
				.verifyComplete();

		latch.await(3, TimeUnit.SECONDS);
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void cancelBodyThenPart(String displayName, DefaultPartHttpMessageReader reader) {
		MockServerHttpRequest request = createRequest(
				new ClassPathResource("simple.multipart", getClass()), "simple-boundary");
		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		StepVerifier.create(result, 1)
				.consumeNextWith(part -> part.content().subscribe(new CancelSubscriber()))
				.thenCancel()
				.verify();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void firefox(String displayName, DefaultPartHttpMessageReader reader) throws InterruptedException {
		testBrowser(reader, new ClassPathResource("firefox.multipart", getClass()),
				"---------------------------18399284482060392383840973206");
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void chrome(String displayName, DefaultPartHttpMessageReader reader) throws InterruptedException {
		testBrowser(reader, new ClassPathResource("chrome.multipart", getClass()),
				"----WebKitFormBoundaryEveBLvRT65n21fwU");
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void safari(String displayName, DefaultPartHttpMessageReader reader) throws InterruptedException {
		testBrowser(reader, new ClassPathResource("safari.multipart", getClass()),
				"----WebKitFormBoundaryG8fJ50opQOML0oGD");
	}

	@Test
	public void tooManyParts() throws InterruptedException {
		MockServerHttpRequest request = createRequest(
				new ClassPathResource("files.multipart", getClass()), "----WebKitFormBoundaryG8fJ50opQOML0oGD");

		DefaultPartHttpMessageReader reader = new DefaultPartHttpMessageReader();
		reader.setMaxParts(1);

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		CountDownLatch latch = new CountDownLatch(1);
		StepVerifier.create(result)
				.consumeNextWith(part -> testBrowserFile(part, "file2", "a.txt", LOREM_IPSUM, latch)).as("Part 1")
				.expectError(DecodingException.class)
				.verify();

		latch.await();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void quotedBoundary(String displayName, DefaultPartHttpMessageReader reader) throws InterruptedException {
		MockServerHttpRequest request = createRequest(
				new ClassPathResource("simple.multipart", getClass()), "\"simple-boundary\"");

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		CountDownLatch latch = new CountDownLatch(2);
		StepVerifier.create(result)
				.consumeNextWith(part -> testPart(part, null,
						"This is implicitly typed plain ASCII text.\r\nIt does NOT end with a linebreak.", latch)).as("Part 1")
				.consumeNextWith(part -> testPart(part, null,
						"This is explicitly typed plain ASCII text.\r\nIt DOES end with a linebreak.\r\n", latch)).as("Part 2")
				.verifyComplete();

		latch.await();
	}

	@ParameterizedDefaultPartHttpMessageReaderTest
	public void utf8Headers(String displayName, DefaultPartHttpMessageReader reader) throws InterruptedException {
		MockServerHttpRequest request = createRequest(
				new ClassPathResource("utf8.multipart", getClass()), "\"simple-boundary\"");

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		CountDownLatch latch = new CountDownLatch(1);
		StepVerifier.create(result)
				.consumeNextWith(part -> {
					assertThat(part.headers()).containsEntry("Føø", Collections.singletonList("Bår"));
					testPart(part, null, "This is plain ASCII text.", latch);
				})
				.verifyComplete();

		latch.await();
	}

	// gh-27612
	@Test
	public void largeBufferForHeaderDoesNotExceedLimit() throws InterruptedException {
		Flux<DataBuffer> body = DataBufferUtils
				.readByteChannel((new ClassPathResource("files.multipart", getClass()))::readableChannel, bufferFactory, 282);

		MediaType contentType = new MediaType("multipart", "form-data", singletonMap("boundary", "----WebKitFormBoundaryG8fJ50opQOML0oGD"));
		MockServerHttpRequest request = MockServerHttpRequest.post("/")
				.contentType(contentType)
				.body(body);

		DefaultPartHttpMessageReader reader = new DefaultPartHttpMessageReader();

		reader.setMaxHeadersSize(230);

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		CountDownLatch latch = new CountDownLatch(2);
		StepVerifier.create(result)
				.consumeNextWith(part -> testPart(part, null, LOREM_IPSUM, latch))
				.consumeNextWith(part -> testPart(part, null, MUSPI_MEROL, latch))
				.verifyComplete();

		latch.await();
	}

	@Test
	void exceedHeaderLimit() {
		MockServerHttpRequest request = createRequest(
				new ClassPathResource("files.multipart", getClass()), "\"----WebKitFormBoundaryG8fJ50opQOML0oGD\"");

		DefaultPartHttpMessageReader reader = new DefaultPartHttpMessageReader();
		reader.setMaxHeadersSize(80);
		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		StepVerifier.create(result)
				.expectError(DataBufferLimitException.class)
				.verify();
	}

	@Test
	void exceedHeaderLimitInSingleBuffer() {
		Flux<DataBuffer> body = DataBufferUtils
				.readByteChannel((new ClassPathResource("files.multipart", getClass()))::readableChannel, bufferFactory, 512);

		MediaType contentType = new MediaType("multipart", "form-data", singletonMap("boundary", "----WebKitFormBoundaryG8fJ50opQOML0oGD"));
		MockServerHttpRequest request = MockServerHttpRequest.post("/")
				.contentType(contentType)
				.body(body);

		DefaultPartHttpMessageReader reader = new DefaultPartHttpMessageReader();
		reader.setMaxHeadersSize(80);
		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

		StepVerifier.create(result)
				.expectError(DataBufferLimitException.class)
				.verify();
	}

	@Test
	void noTokenRequestedWhileCreatingFile() throws InterruptedException {
		ExecutorService executor = Executors.newSingleThreadExecutor();
		Scheduler scheduler = Schedulers.fromExecutorService(executor);
		CountDownLatch fileCreation = new CountDownLatch(1);
		// hold back the blocking operations (i.e. file creation) until released
		executor.execute(() -> {
			try {
				fileCreation.await();
			}
			catch (InterruptedException ex) {
				Thread.currentThread().interrupt();
			}
		});
		try {
			DefaultPartHttpMessageReader reader = new DefaultPartHttpMessageReader();
			reader.setStreaming(false);
			reader.setMaxInMemorySize(10);
			reader.setBlockingOperationScheduler(scheduler);

			MockServerHttpRequest request = createRequest(
					new ClassPathResource("files.multipart", getClass()), "----WebKitFormBoundaryG8fJ50opQOML0oGD");
			Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());

			List<Part> parts = new CopyOnWriteArrayList<>();
			AtomicReference<Throwable> error = new AtomicReference<>();
			CountDownLatch done = new CountDownLatch(1);
			BaseSubscriber<Part> subscriber = new BaseSubscriber<Part>() {
				@Override
				protected void hookOnSubscribe(Subscription subscription) {
					request(1);
				}
				@Override
				protected void hookOnNext(Part part) {
					parts.add(part);
				}
				@Override
				protected void hookOnError(Throwable throwable) {
					error.set(throwable);
				}
				@Override
				protected void hookFinally(SignalType type) {
					done.countDown();
				}
			};
			result.subscribe(subscriber);

			// the first part is now waiting for its file to be created: request more
			subscriber.request(1);
			fileCreation.countDown();

			assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
			assertThat(error.get()).isNull();
			assertThat(parts).hasSize(2);

			CountDownLatch latch = new CountDownLatch(2);
			testBrowserFile(parts.get(0), "file2", "a.txt", LOREM_IPSUM, latch);
			testBrowserFile(parts.get(1), "file2", "b.txt", MUSPI_MEROL, latch);
			assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
		}
		finally {
			fileCreation.countDown();
			scheduler.dispose();
		}
	}

	private void testBrowser(DefaultPartHttpMessageReader reader, Resource resource, String boundary)
			throws InterruptedException {

		MockServerHttpRequest request = createRequest(resource, boundary);

		Flux<Part> result = reader.read(forClass(Part.class), request, emptyMap());
		CountDownLatch latch = new CountDownLatch(3);
		StepVerifier.create(result)
				.consumeNextWith(part -> testBrowserFormField(part, "text1", "a")).as("text1")
				.consumeNextWith(part -> testBrowserFormField(part, "text2", "b")).as("text2")
				.consumeNextWith(part -> testBrowserFile(part, "file1", "a.txt", LOREM_IPSUM, latch)).as("file1")
				.consumeNextWith(part -> testBrowserFile(part, "file2", "a.txt", LOREM_IPSUM, latch)).as("file2-1")
				.consumeNextWith(part -> testBrowserFile(part, "file2", "b.txt", MUSPI_MEROL, latch)).as("file2-2")
				.verifyComplete();
		latch.await();
	}

	private MockServerHttpRequest createRequest(Resource resource, String boundary) {
		return createRequest(resource, boundary, BUFFER_SIZE);
	}

	private MockServerHttpRequest createRequest(Resource resource, String boundary, int bufferSize) {
		Flux<DataBuffer> body = DataBufferUtils
				.readByteChannel(resource::readableChannel, bufferFactory, bufferSize);

		MediaType contentType = new MediaType("multipart", "form-data", singletonMap("boundary", boundary));
		return MockServerHttpRequest.post("/")
				.contentType(contentType)
				.body(body);
	}

	private void testPart(Part part, @Nullable String expectedName, String expectedContents, CountDownLatch latch) {
		if (expectedName != null) {
			assertThat(part.name()).isEqualTo(expectedName);
		}

		Mono<String> content = DataBufferUtils.join(part.content())
				.map(buffer -> {
					byte[] bytes = new byte[buffer.readableByteCount()];
					buffer.read(bytes);
					release(buffer);
					return new String(bytes, UTF_8);
				});

		content.subscribe(s -> assertThat(s).isEqualTo(expectedContents),
				throwable -> {
					throw new AssertionError(throwable.getMessage(), throwable);
				},
				latch::countDown);
	}


	private static void testBrowserFormField(Part part, String name, String value) {
		assertThat(part).isInstanceOf(FormFieldPart.class);
		assertThat(part.name()).isEqualTo(name);
		FormFieldPart formField = (FormFieldPart) part;
		assertThat(formField.value()).isEqualTo(value);
	}

	private static void testBrowserFile(Part part, String name, String filename, String contents, CountDownLatch latch) {
		try {
			assertThat(part).isInstanceOf(FilePart.class);
			assertThat(part.name()).isEqualTo(name);
			FilePart filePart = (FilePart) part;
			assertThat(filePart.filename()).isEqualTo(filename);

			Path tempFile = Files.createTempFile("DefaultMultipartMessageReaderTests", null);

			filePart.transferTo(tempFile)
					.subscribe(null,
							throwable -> {
								throw Exceptions.bubble(throwable);
							},
							() -> {
								try {
									verifyContents(tempFile, contents);
								}
								finally {
									latch.countDown();
								}

							});
		}
		catch (Exception ex) {
			throw new AssertionError(ex);
		}
	}

	private static void verifyContents(Path tempFile, String contents) {
		try {
			String result = String.join("", Files.readAllLines(tempFile));
			assertThat(result).isEqualTo(contents);
		}
		catch (IOException ex) {
			throw new AssertionError(ex);
		}
	}


	/**
	 * {@link NettyDataBufferFactory} that keeps track of the buffers it allocated, so that
	 * tests can verify that all of them have been released.
	 * <p>Contrary to {@code LeakAwareDataBufferFactory} this factory does not wrap the
	 * buffers it hands out: {@link MultipartParser} joins the header buffers of a part
	 * through {@link NettyDataBufferFactory#join(List)}, which only accepts
	 * {@link NettyDataBuffer} instances. Slices retain their parent buffer, so a slice
	 * that is not released keeps the allocated buffer it originates from allocated.
	 * <p>All instances share a single {@link PooledByteBufAllocator}: every allocator
	 * retains its own pool chunks, so creating one per test would exhaust the heap.
	 */
	private static final class LeakCheckingDataBufferFactory extends NettyDataBufferFactory {

		private static final PooledByteBufAllocator allocator = new PooledByteBufAllocator();

		private final List<NettyDataBuffer> created = new CopyOnWriteArrayList<>();

		LeakCheckingDataBufferFactory() {
			super(allocator);
		}

		@Override
		public NettyDataBuffer allocateBuffer() {
			return track(super.allocateBuffer());
		}

		@Override
		public NettyDataBuffer allocateBuffer(int initialCapacity) {
			return track(super.allocateBuffer(initialCapacity));
		}

		private NettyDataBuffer track(NettyDataBuffer buffer) {
			this.created.add(buffer);
			return buffer;
		}

		/**
		 * Wait up to the given timeout for all allocated buffers to be released, and
		 * throw an {@link AssertionError} for those that are still allocated.
		 */
		void checkForLeaks(Duration timeout) {
			Instant start = Instant.now();
			while (true) {
				List<NettyDataBuffer> leaks = this.created.stream()
						.filter(PooledDataBuffer::isAllocated)
						.collect(Collectors.toList());
				if (leaks.isEmpty()) {
					return;
				}
				if (Instant.now().isBefore(start.plus(timeout))) {
					try {
						Thread.sleep(50);
					}
					catch (InterruptedException ex) {
						Thread.currentThread().interrupt();
					}
					continue;
				}
				throw new AssertionError(leaks.size() + " buffer leak(s) detected: " + leaks);
			}
		}
	}


	private static class CancelSubscriber extends BaseSubscriber<DataBuffer> {

		@Override
		protected void hookOnSubscribe(Subscription subscription) {
			request(1);
		}

		@Override
		protected void hookOnNext(DataBuffer buffer) {
			DataBufferUtils.release(buffer);
			cancel();
		}

	}

	@Retention(RetentionPolicy.RUNTIME)
	@Target(ElementType.METHOD)
	@ParameterizedTest(name = "[{index}] {0}")
	@MethodSource("org.springframework.http.codec.multipart.DefaultPartHttpMessageReaderTests#messageReaders()")
	public @interface ParameterizedDefaultPartHttpMessageReaderTest {
	}

	public static Stream<Arguments> messageReaders() {
		DefaultPartHttpMessageReader streaming = new DefaultPartHttpMessageReader();
		streaming.setStreaming(true);

		DefaultPartHttpMessageReader inMemory = new DefaultPartHttpMessageReader();
		inMemory.setStreaming(false);
		inMemory.setMaxInMemorySize(1000);

		DefaultPartHttpMessageReader onDisk = new DefaultPartHttpMessageReader();
		onDisk.setStreaming(false);
		onDisk.setMaxInMemorySize(100);

		return Stream.of(
				arguments("streaming", streaming),
				arguments("in-memory", inMemory),
				arguments("on-disk", onDisk)
				);
	}


}
