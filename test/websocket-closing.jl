
@testset "WebSocket Connection Closing Tests" begin
    @testset "Connection State After Browser Close" begin
        app = App() do session, request
            return DOM.div(
                "WebSocket Close Test",
                dataTestId="websocket-test"
            )
        end
        display(edisplay, app)
        session = app.session[]

        # Wait for connection to be established
        success = Bonito.wait_for(timeout=5) do
            result = run(edisplay.window, "window.WEBSOCKET && window.WEBSOCKET.isopen()")
            return result == true
        end
        @test success == :success
    end

    @testset "Direct WebSocket Close Behavior" begin
        app = App() do session, request
            return DOM.div(
                "Direct Close Test",
                dataTestId="direct-close-test"
            )
        end
        display(edisplay, app)
        session = app.session[]

        # Wait for connection
        Bonito.wait_for(timeout=5) do
            run(edisplay.window, "window.WEBSOCKET && window.WEBSOCKET.isopen()")
        end

        # Close the websocket directly
        wsopen = run(edisplay.window, """
            window.WEBSOCKET.close();
            window.WEBSOCKET.isopen();
        """)
        # Check that websocket is closed after direct close
        @test false == wsopen
        success = Bonito.wait_for(timeout=5) do
            # Test reconnect!
            return run(edisplay.window, "window.WEBSOCKET.isopen()")
        end
        @test success == :success
        @test isopen(session)
        @test isopen(Bonito.root_session(session))
        @test isready(Bonito.root_session(session))
    end
end

@testset "a second socket for a live session is refused" begin
    # A page carrying a session id that is already live elsewhere — a notebook's
    # static HTML export opened next to the notebook, a duplicated tab — must
    # not take the session over. The server probes the current page and, when
    # it answers, closes the newcomer with `DUPLICATE_CONNECTION_CODE`;
    # Websocket.js then stops retrying and the page stays a static snapshot.
    app = App() do session, request
        return DOM.div("Duplicate Connection Test"; dataTestId="duplicate-test")
    end
    display(edisplay, app)
    session = app.session[]
    connected = Bonito.wait_for(timeout=5) do
        run(edisplay.window, "window.WEBSOCKET && window.WEBSOCKET.isopen()") == true
    end
    @test connected == :success
    code = run(edisplay.window, """
        new Promise(resolve => {
            const ws = new WebSocket(window.WEBSOCKET.url);
            ws.onclose = evt => resolve(evt.code);
            setTimeout(() => resolve(-1), 5000);
        })
    """)
    @test code == Bonito.DUPLICATE_CONNECTION_CODE
    # ...and the live page is untouched.
    @test run(edisplay.window, "window.WEBSOCKET.isopen()") == true
    @test isopen(Bonito.root_session(session))
    @test isready(Bonito.root_session(session))
end
